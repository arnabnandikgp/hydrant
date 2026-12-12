# Architecture

## Pipeline

```
validator thread -> ring::Lane::publish -> shared-memory ring (one lane per publishing thread)
  -> pump thread: reads the ring, writes each update to the journal, records lost updates
  -> journal: pooled segments, fixed memory budget, oldest evicted first
  -> shard threads: match records to sessions, serve HTTP/2
  -> gRPC clients
```

## Ring

- Each validator publishing thread writes to its own lane of a shared-memory ring.
- The reader holds an exclusive `flock` on `<events-dir>.hydrant/reader-<stream>.lock` until the pump has closed the journal, so a second reader of the stream gets `ReaderRunning`.
- The lock lives outside the events directory because the validator wipes that directory when it starts.
- The server waits until the stream is published.
- A full subscriber table (`SubscriberSlotsExhausted`) or a schema mismatch stops the server, at startup or on re-attach.
- When the publisher replaces the queue, the reader re-attaches and appends a `Reconnected` gap.
- The stream watcher re-scans the stream directory every 20 ms and, on Linux only, checks a pidfd of the publisher.
- A reader joins at the oldest retained message, so a queue found up to 20 ms late loses nothing.
- A live queue that cannot be joined, because of another schema or no free subscriber slot, stops the server with status 1.

## Pump

- One pump thread reads every lane, merges them in position order and writes the journal.
- It never waits for a reader to read: a client, a follower in another process and a shard that stalls or dies hold nothing it needs. A shard pins at most two journal segments, the journal keeps two for each shard outside its budget, and the pump takes another segment.
- A full ring, a torn update, a replaced ring or a dead publisher becomes a gap record in the journal.
- On an empty ring the pump spins briefly, then parks on the ring's futex until a publish wakes it or 20 ms pass, and it holds no core while parked.
- The first publish after the pump parks pays one wake syscall, and other publishes only read the parked flag.

## Journal

- The journal holds pooled segments within a fixed memory budget and evicts the oldest first.
- Each account is encoded once, as protobuf bytes.
- The journal keeps filling for later `from_slot` replays.

## Shards

- There is one shard per CPU given to `--pin-shards`, else the available parallelism minus 3 (pump, reader, acceptor), at least 1.
- Each accepted connection goes to the least loaded shard.
- Each shard runs its own current-thread runtime and journal cursor.
- A shard offers a record only to sessions whose filters match, using indexes by pubkey, owner, memcmp window and data size, plus a scan list.
- The memcmp index holds at most 64 distinct `(offset, length)` windows, one lookup per record each. Filters of further windows are scanned.
- Each record starts every list of routes one entry later than the record before, so no session is always matched, queued and woken first.
- A shard that has drained the journal polls its head for 12 µs before it parks, so appends inside a burst wake nobody.
- A shard with no session is dormant: it reads no journal, holds no segment and wakes only for a new session, the journal's end or its 2.5 s tick.
- A new session on a dormant shard starts at the journal head, and a `from_slot` replays as on any shard.

## Clients

- A queued record carries a 64-bit mask of the filters it matched.
- Payloads under 16 KiB are copied into the response buffer, and larger ones are sent by reference.
- A client that accepts gzip or zstd gets each message compressed into its own buffer, see [grpc.md](grpc.md).
- A session whose queue is full reads from the journal, and it is closed only if records it still needs were evicted.
- A connection is closed after 10 s without a keepalive answer (pings every 30 s), without an HTTP/2 preface, or without closing after the server finished.
- On Linux, `TCP_USER_TIMEOUT` = 40 s bounds unacknowledged data.

## Stopping and restarting

After a SIGINT or SIGTERM:

- Everything the reader took from the ring is delivered or journaled before the final status.
- A partly read update is finished first, since the publisher makes all cells of one update visible at once.
- The reads stop after the stream's lane count times the cells of the largest update.
- An update still incomplete then is dropped, and the next reader reports it as one `Torn` gap.
- The process may keep serving its clients until 5 s after the signal.

After a kill -9, updates read but not yet appended are lost.

The next reader:

- A reader never releases its subscriber slot, so a SIGTERM leaves the ring exactly as a kill -9 does.
- It keeps its mapping of the ring as well, until the process exits: the ring's library unmaps only when it releases the slot.
- The next reader joins the recorded queue and takes over the slot, at the old cursors if the previous reader had attached.
- It reports nothing before its first update on each lane, then exactly the attempts skipped.
- Attempts rejected between the previous reader's last read and that first update cannot be known.
- If the record names another queue, the validator restarted, and the reader joins the new queue at its oldest retained message.
- A reader joins the slot with a random owner tag, which the reader lock records with the queue before the join and hands down to the next reader. The ring keeps the tag in the slot and takes the slot over only for the same tag.
- A subscriber that is not hydrant joins with no tag, so it keeps a slot it took after a reader was killed, and the next reader is refused with `SlotHeldByAnotherSubscriber`. It is refused until that subscriber leaves the slot or the stream is published anew.
- The same refusal meets a reader whose state directory differs from the one of the killed reader, for example the same events directory mounted at another path. A reader of the killed reader's state directory takes the slot over.
- A reader lock written by a hydrant from before owner tags records none. The next reader then takes the slot over whoever holds it, as before, until the validator publishes the stream anew. Run no other subscriber on a stream while its lock is of that kind.

While no reader runs:

- The slot keeps the unread cells.
- Once a lane is full, the validator's publishes on it are refused and counted, at the cost of one comparison and one increment, never a wait.
- The next reader delivers the kept cells, then one `Dropped` gap with the exact count when the lane next publishes.

After either kind of stop:

- The next server journals the updates published while none ran, before any client can subscribe.
- Its journal starts mid-slot, so a `from_slot` inside its first slot gets `OUT_OF_RANGE` with the next slot.
- The rest of the interrupted slot reaches no client.

## Ring sizing

- `ACCOUNT_RING` in `solana-hydrant/src/account_event.rs` sizes the ring: `RingPlan::DEFAULT.with_publishing_threads(64).with_peak_cells_per_second(50_000).with_worst_reader_stall(Duration::from_millis(100))`.
- Its numbers (64 threads, 50,000 cells/s, 100 ms) are provisional, not measured.
