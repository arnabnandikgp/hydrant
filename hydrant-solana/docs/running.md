# Running the daemon

How to start, configure, stop and monitor the `hydrant-solana` daemon.

## Quick start

Live ring (Linux). Start the publisher first. It creates the stream. Start a client once the daemon prints `listening on 127.0.0.1:10000`. The first `cargo run` of the daemon builds it again for some seconds, and a client started before that line is refused the connection.

```
EV=/tmp/hydrant-events    # must not hold a stream yet
cargo run --release -p hydrant-solana --example publish -- $EV
cargo run --release -p hydrant-solana --bin hydrant-solana -- --events-dir $EV --grpc 127.0.0.1:10000 --metrics 127.0.0.1:10001
cargo run --release -p hydrant-solana --example grpc
```

From a capture (any platform):

```
cargo run --release -p hydrant-solana --bin hydrant-solana -- --capture hydrant-solana/tests/fixtures/capture-small.bin --pace max --wait-for 1
cargo run --release -p hydrant-solana --example grpc
```

## Load tools

To load a daemon, run the `publish_load` and `grpc_load` benches instead of the examples:

```
cargo bench -p hydrant-solana --bench publish_load -- --events-dir $EV --rate 20000 --size 300 --big-every 1000 --big-size 1048576
cargo bench -p hydrant-solana --bench grpc_load -- 127.0.0.1:10000 4
```

`grpc_load <addr> <clients> [owner:<pubkey> | accounts:<pubkey>,...] [gzip | zstd]` opens that many subscriptions and, once the daemon has ended every stream, prints messages, uncompressed bytes and throughput per client. With an encoding it accepts compressed responses.

It also prints latency percentiles, per client and over all clients. The latency of an account update is the client's wall clock when the message is decoded, minus the update's `created_at`. `created_at` is the publisher's stamp mapped to wall time, or the daemon's wall clock when the publisher did not stamp the update. So the figure is only meaningful when the client's clock agrees with the daemon's, as it does on the same machine. Clients are numbered in the order they were started. Percentiles come from a histogram and are rounded up by at most 1.6%.

## Commands

| command | does |
|---|---|
| `hydrant-solana [--ledger <dir>] [flags]` | Serve the live ring of the validator whose ledger is `<dir>`, by default `ledger`, as `agave-validator`. |
| `hydrant-solana --events-dir <dir> [flags]` | Serve the live ring in `<dir>`, for a ring outside a ledger. |
| `hydrant-solana --capture <file> [--pace max\|realtime] [--wait-for N] [flags]` | Serve a capture, for development. Excludes `--ledger`, `--events-dir`, `--pump-spin-us` and `--pump-batch-size`. `--wait-for` counts gRPC subscribers only. |
| `cargo bench -p hydrant-solana --bench capture_inspect -- <capture>` | Print ordering, burst and lag measurements. |
| `cargo bench -p hydrant-solana --bench capture_replay -- <capture> [--shards N]` | Run the in-process pipeline at full speed and print its report. |

The two bench programs run in `hydrant-solana/`, so a relative capture path starts there.

## Server flags

| flag | default | meaning |
|---|---|---|
| `--ledger <dir>` | `ledger`, as `agave-validator`, when neither `--events-dir` nor `--capture` is given | Read the live ring Agave writes under its ledger, as `--events-dir <dir>/events`. A `<dir>` that is not a directory refuses the start. |
| `--events-dir <dir>` | none, excludes `--ledger` and `--capture` | Read the live ring in `<dir>/event-streams`. A parent of `<dir>` that is not a directory refuses the start. |
| `--grpc <addr\|unix://path>` | `127.0.0.1:10000` | Listening address. Repeat for several. All feed the same shards. |
| `--tls-cert <pem>`, `--tls-key <pem>` | plain TCP | Serve TLS. See [TLS](#tls). |
| `--x-token <token>` | none | Require this `x-token` header. |
| `--metrics <addr>` | off | Serve `GET /metrics`. See [Metrics](#metrics). |
| `--pin-pump <cpu>`, `--pin-shards <cpu,...>` | none | CPU affinity on Linux, one CPU per shard in order. A warning elsewhere. |
| `--pump-spin-us <us>` | 12 | Microseconds the pump polls the validator's ring after the last update before it sleeps. Above the gap between updates the pump never sleeps: it keeps its core busy, the validator pays no wake syscall and readers see each update about a microsecond sooner. Not with `--capture`. |
| `--pump-batch-size <cells>` | unset, scalar reads | Opt into live input batches of 1 through 32 cells. Each reservation takes available cells from one lane without waiting to fill. A large account can span many reservations. A value of 1 uses the batch API. Omit the flag for the original reader. Larger values can delay other lanes. Incompatible with `--capture`. |
| `--shared-ring DIR` | off | Share the journal locally. See [Sharing the journal](#sharing-the-journal). |
| `--rdma <addr>` | off | Export the shared journal over RDMA. Needs `--shared-ring` and Linux. See [Exporting over RDMA](#exporting-over-rdma). |
| `--rdma-pace spin\|park` | `park` | `spin` keeps the exporter's core busy for the lowest latency. `park` spins 12 µs after the last update, then sleeps until the journal moves. It spins on while a reader's ring is full, until the reader makes room. |
| `--rdma-secret-file <file>` | none | Admit only RDMA readers that prove this secret: 64 hex characters or 32 raw bytes. |
| `--journal-bytes N` | 10737418240 (10 GiB) | Journal budget. Sets the replay depth. See [Sizing the journal](#sizing-the-journal). |
| `--max-filters N` | 128 | Account filters per request (plugin: `accounts.max`, unlimited there). |
| `--max-data-slices N` | unlimited | Data slices per request. |
| `--max-request-kib N` | 4096 | Largest request message, for `Subscribe` and the unary methods, also after decompression. |
| `--max-cuckoo-bytes N` | 1048576 (1 MiB) | Largest `data` of one `cuckoo_accounts_filter`. |
| `--match-all allow\|forbid` | `allow` | `forbid` refuses a filter with no `account`, `owner` or `cuckoo_accounts_filter` (plugin: `any: false`). |
| `--max-account-keys N`, `--max-owner-keys N` | unlimited | Pubkeys per filter (plugin: `account_max`, `owner_max`). |
| `--reject-accounts k,...`, `--reject-owners k,...` | none | Refuse a filter naming one of these pubkeys. `--reject-accounts` also refuses every `cuckoo_accounts_filter`. |
| `--max-subscriptions N` | 1000 | Concurrent `Subscribe` streams per subscriber before `--subscription-limit` applies. By default one over it is logged and served, not refused. |
| `--subscription-limit log\|enforce` | `log` | Over the limit: `log` prints a line and admits. `enforce` answers `RESOURCE_EXHAUSTED`, "max subscription limit exceeded". |
| `--max-ip-connections N` | unlimited | Open TCP connections per peer IP. Extra ones are closed at once. |
| `--trust-subscription-id` | off | Key subscribers by the client's `x-subscription-id` header instead of the peer IP. Only behind a proxy that sets the header, since a client can send any value. |
| `--max-streams N` | 128 | Open HTTP/2 streams per connection, advertised as `SETTINGS_MAX_CONCURRENT_STREAMS`. A stream above it is reset with `REFUSED_STREAM` and the connection stays open. |

- A ledger that is not there, or with `--events-dir` a parent directory that is not, refuses the start with status 2, naming the path, before anything is bound: `no ledger at <dir>: give --ledger the directory agave-validator was given as --ledger`.
- Waiting for the stream: a missing events directory or stream is waited for, with no timeout, since the validator wipes and creates `<ledger>/events` again at start and may start after the daemon. The daemon prints once to standard error `waiting for the validator to create the account stream in <dir>`, and nothing when the stream is already there.
- The reader lock is `<dir>.hydrant`, `<ledger>/events.hydrant` with `--ledger`, outside the events directory, which the validator wipes at start. A reader also locks the ring's own file, so two servers that reach one events directory by different paths or mounts, and so keep different lock directories, exclude each other in the same way.
- A `unix://` socket replaces a stale file, gets mode 0660, and is removed when the server stops listening (at once on a stop). It stays plain under TLS.
- `--x-token` covers `Subscribe`, `SubscribeReplayInfo`, `Ping` and `GetVersion`. A missing or wrong value gets `UNAUTHENTICATED`, "No valid auth token". Without the flag the header is ignored.
- `--metrics` runs on its own thread. Other paths get 404. Other methods on `/metrics` get 405.
- Below the minimum `--journal-bytes`, the server refuses to start and prints the minimum.
- `--reject-owners` on a live ring (`--ledger` or `--events-dir`) also drops updates of those owners before the journal, for every subscriber, counted in `rejected_owner_updates`. `--capture` checks only requests. An empty list adds nothing to the update path.
- `--max-streams` counts every open stream: `Subscribe`, `Health/Watch` and unary calls in flight. tonic and Go clients queue calls above the advertised limit, so a client that puts more than 128 subscriptions on one connection needs a higher value or more connections.
- A subscriber is keyed by the peer IP, and the `x-subscription-id` header is ignored. With `--trust-subscription-id` the header is the key when present. A unix socket without a key is not counted.

### Sharing the journal

`--shared-ring DIR` (Linux only) backs the journal with a sealed memfd, published as the symlink `DIR/journal` to `/proc/<pid>/fd/<n>`. A clean end removes it.

| flags | runs |
|---|---|
| neither `--grpc` nor `--shared-ring` | gRPC on `127.0.0.1:10000` |
| `--shared-ring` | Pump, journal and metrics only. gRPC-only options are refused: `--pin-shards`, limits, quotas, `--x-token`, TLS. With `--capture`, also `--wait-for` and `--reject-owners`, which act on gRPC subscribers only: the capture is replayed at once and the daemon exits with status 0 at its end. |
| both | Both. |

`--rdma` adds the RDMA exporter to either mode.

- Readers must share the daemon's user, machine and pid namespace. `DIR/journal` and `DIR/bell` link into `/proc/<pid>/fd`.
- The journal file has mode `0400` and the bell `0600`, so a reader opens the journal read-only and cannot map it for writing. Both are sealed against resizing and against further seals.
- The mode guards against a mistaken write. It is not a boundary inside one user: the daemon's user can change the mode back, or trace the daemon. Root can open both files for writing.
- A reader checks that both links name the same daemon process and that both files are sealed against shrinking.
- A reader maps the journal only up to its large area. It reads large updates with `pread`.
- A reader never slows the daemon. The daemon never waits for it.
- A reader a whole journal behind gets `Lapped` and resumes at the oldest retained update.
- A killed daemon leaves dangling links until the next start replaces them. The `ring` example waits for that start.
- Without `--grpc`, `--metrics` is bound before the journal is published, so an address in use refuses the start with status 1 and leaves the links of a daemon still serving `DIR` as they were.

### Exporting over RDMA

`--rdma ADDR` serves the shared journal to readers on other machines from inside the daemon. A reader is an `hydrant_rdma::Remote`, or `hydrant_solana::Receiver::over(Remote::connect(addr)?)` for accounts.

```
cargo build --release -p hydrant-solana
hydrant-solana --ledger $LEDGER --shared-ring /run/hydrant --grpc 127.0.0.1:10000 --rdma 192.168.1.5:9300 --rdma-secret-file /etc/hydrant/rdma.key
```

- The exporter uses `libibverbs.so.1` (`libibverbs1` on Debian and Ubuntu), opened only when `--rdma` is given: a daemon without it starts, and one given `--rdma` on a machine without it stops at start with an error that names the package. Off Linux the daemon refuses `--rdma` with status 2 before it starts.
- `--shared-ring` is required: the exporter attaches each reader to the journal shared there. Without `--grpc` the daemon serves the shared journal and RDMA, no gRPC.
- With `--capture` the exporter serves the journal the capture is replayed into. Nothing waits for an RDMA reader: one reads from the newest update when it connects, so give `--pace realtime`, or read from a slot the journal still holds. At the end of the capture the exporter stops as in step 4 of [Stopping and restarting](#stopping-and-restarting).
- `ADDR` is an address of the RDMA interface, or `0.0.0.0` or `::`: the device is found from each connection's local address. The daemon prints `rdma: listening on <addr>`.
- The address is bound before the reader lock is taken. One still in use after 1 s refuses the start with status 1: `cannot listen on [<addr>]: ...`. The second covers a predecessor that is closing it.
- An unreadable or malformed `--rdma-secret-file` refuses the start with status 1, naming the file. Readers prove the same secret. Without one, anyone who can reach `ADDR` reads the whole stream, unencrypted.
- One `hydrant-rdma` thread serves every reader. A door thread runs the handshakes and a reaper thread destroys the queue pairs of readers that left.
- An exporter that fails, for example on a device error, stops the daemon as a signal would and exits with status 1: `error: the RDMA export on <addr> failed: ...`.
- Readers at the head are not capped. At most 32 readers that started from a slot are served at once. More: [hydrant-rdma](../../hydrant-rdma/README.md).
- [`examples/rdma.rs`](../examples/rdma.rs) shows the library calls: its `export` is this exporter as a program of its own, and its `receive` prints the accounts exported at an address.

## Stopping and restarting

SIGINT or SIGTERM starts a stop. In order, the server:

1. Closes every listener (`--grpc`, `--metrics`, `--rdma`) and removes `unix://` socket files. The RDMA listener closes within 20 ms.
2. Stops reading the ring, journals every update it already read, and closes the journal.
3. Releases the reader lock.
4. With `--rdma`, stops the exporter once every reader took every journaled update and the end of the journal. A reader that has not after a second is sent the end at once, and the exporter stops within about another second.

Until step 3, a new server on the same ring exits with status 1: `another reader of this stream holds the reader lock or the claim on the queue`. After it, every old address is free.

While it drains, the old server:

- Never touches the ring, lock file or socket paths again. A new server on the same port or path does not affect its connections.
- Answers no scrape. Both servers hold their journals.
- Sends each reading client every journaled update matching its filters, then `UNAVAILABLE` with the resume slot of the last update sent. That slot is replayed on resume, so its updates come again.
- Sends each RDMA reader every journaled update, then the end of the stream (`Received::Ended`). A new RDMA caller is refused.
- Resets connections still open 5 s after the signal. Those clients get no status.

A second signal exits at once with status 1.

| other end | result |
|---|---|
| Ledger missing at start | Exits with status 2 naming the path, before anything is bound. |
| Capture ends | Every stream closes `OK`. Exits with status 0. |
| Ring unreadable (validator re-created it with another schema, or no free subscriber slot) | Prints the error. Streams get queued messages and `UNAVAILABLE` with the resume slot, so clients reconnect. Exits with status 1 for the supervisor. |

### Restart without losing updates

Start the successor when you send the signal, and retry while it is refused:

```
kill -TERM "$old"; until hydrant-solana --ledger …; do sleep 0.01; done
```

- The ring covers only as long as its busiest lane takes to fill (8,192 cells).
- A non-reading client keeps the old process alive the full 5 s. The retry keeps the ring read meanwhile.
- A successor started after the exit loses what was published meanwhile, reported as `dropped`.
- With `--rdma`, the successor binds the same address as soon as the old server closed it in step 1, so it never waits on the old exporter. RDMA readers get every update the old server journaled, then `Ended`. They connect again (refused until the successor is bound) and read from the successor's newest update. The successor's journal holds only what it read itself, so a reader that seeks to a slot it missed gets `Incomplete` when that slot started before the successor did.
- Replacing a daemon built on the earlier ring pins ([UPSTREAM.md](../../UPSTREAM.md#validator)) costs one gap a lane: the successor cannot read the owner tag the older daemon left in the slot, so it joins again at the newest message and skips what the older daemon left unread, and it reports that as `missed_before_attach` on each lane's first update. A validator restart creates the stream anew instead.

systemd: run two instances of a template unit with `Restart=on-failure` and `RestartSec=10ms` in `[Service]` and `StartLimitIntervalSec=0` in `[Unit]`. Restart with `systemctl kill --signal=TERM hydrant@a; systemctl start hydrant@b`. Plain `systemctl restart` waits for the exit.

## TLS

Needs Linux. macOS refuses the flags at start.

- Give `--tls-cert` and `--tls-key` together. Key: PKCS#8, PKCS#1 or SEC1.
- Applies to every TCP listener.
- TLS 1.3 or 1.2, ALPN `h2`. No client certificates, TLS 1.3 session tickets or 0-RTT.
- Handshake limit: 10 s, as for the HTTP/2 preface.
- Shutdown sends `close_notify` before FIN. Evicted or drained-out connections are still reset.

| version | encryption |
|---|---|
| 1.3 | Kernel TLS. Served like plain TCP. Never falls back to user space. |
| 1.2 | rustls in user space, as in the plugin. One encryption copy per byte, and at most 64 KiB of encrypted records held per connection. Kernel TLS 1.2 is not used. |

A 1.2 client that stops reading is no longer written to past that bound, and is evicted like a plain one.

**Suites.** TLS 1.3: the three the kernel accepts. TLS 1.2: the six ECDHE suites (AES-128-GCM, AES-256-GCM, ChaCha20-Poly1305, each with ECDSA and RSA), the plugin's rustls defaults. The server's order wins: ChaCha20-Poly1305, AES-256-GCM, AES-128-GCM. To prefer AES-GCM, reorder `PREFERENCE` in `hydrant-grpc/src/tls/certified.rs`.

**Kernel.** Load `tls` (`modprobe tls`). Linux 5.1+ for TLS 1.3 with AES-GCM. 5.11+ for ChaCha20-Poly1305. At start the server installs each cipher on a loopback connection and offers only the accepted ones for 1.3. If none work or the module is missing, it refuses to start and says why.

A TLS 1.3 application-data record of no bytes (RFC 8446 §5.1) is skipped, never taken for the end of the stream. This is a guard: Linux 6.8 did not hand such a record to the reader in our test, so the fault was not reproduced there.

**Reload.** The pair is re-read on the next TLS accept after either file's modification time changes. Each shard looks at the two files at most once a second, so an accept can be served the old pair for up to a second after the change. A pair that fails to load (half written, mismatched) keeps the old one and prints a line.

### Drains instead of key renewal

The server never renews keys. It drains the connection: queued messages and `UNAVAILABLE` with the resume slot on each stream, then GOAWAY, `close_notify`, FIN. The client loses nothing and resumes with `from_slot` on a new connection. Triggers:

- **AES-GCM record limit.** RFC 8446 §5.5 allows 2^24.5 records per key. A 63 MB/s firehose client passes that in under two hours. The drain starts at three quarters of 2^24. A kernel connection that still reaches 2^24 sends `close_notify` and FIN, waits up to 10 s for the client to close, and is dropped. ChaCha20-Poly1305 has no such limit, so only a client offering AES-GCM alone hits it.
- **Client TLS 1.3 `KeyUpdate`.** Reading stops at that record. Later client frames are never read, so a stream with more queued than the client's flow-control window ends with a transport error and resumes the same way. The socket is then watched only for the client's FIN or reset, which ends the connection at once. A client that does neither within 10 s is dropped. rustls, Go and tonic clients never send one on their own at subscription volume.

Not supported, unlike the plugin: SNI certificate directory (`cert_dir`), TLS 1.3 key renewal in either direction, post-quantum key exchange (a client offering X25519MLKEM768 and X25519 gets X25519).

## `publish_load` flags

| flag | default | meaning |
|---|---|---|
| `--events-dir <dir>` | required | Ring directory. |
| `--rate <accounts/s>` | 10000 | Synthetic rate. |
| `--size <bytes>` | 200 | Synthetic update size. |
| `--big-every <ms>`, `--big-size <bytes>` | none, 1048576 | One big update per interval, and its size. |
| `--secs <n>` | unbounded | Run time. |
| `--capture <file> [--pace realtime\|max]` | realtime | Republish a capture instead. |

- Prints published and dropped counts at the end. A full ring drops and counts the update, like the validator hook.
- In a validator, the accounts-commit hook calls `publish(header, data)` from each committing thread (`hydrant-solana/examples/publish.rs`).

## Sizing the journal

Replay window = usable journal bytes / bytes per second of traffic.

- `segment` = largest power of two ≤ `budget / 256`, at least 256 KiB. `pool = budget / segment`.
- A segment is at most 2 GiB, so a budget of 1 TiB or more is refused at start, like one above the machine's memory.
- `usable = (pool - 2 x shards) x segment`. Each shard may pin two evicted segments.
- Update with `d` data bytes, `d + 256 <= 16 KiB`: costs `d + 384`.
- Larger: `128 + class(d + 256)`, plus 0 to `class` of shared segment arena. `class` rounds up to an eighth of the power of two below (32, 36, 40 KiB, ...), at most 12.5 % over.
- All updates under 16 KiB: `window_seconds = usable / (updates_per_second x 384 + data_bytes_per_second)`.
- All data in updates over 16 KiB: at most `usable / (updates_per_second x 128 + 2 x 1.125 x data_bytes_per_second)`.
- Slots = seconds / 0.4.
- An RDMA reader's landing ring does not grow with the budget. It is the smallest power of two that holds two of the largest updates with their framing, each counted as its size plus 16 KiB rounded up to a power of two: 64 MiB for 10 MiB accounts.

Mainnet example (one 60 s capture, December 2026: 63.4 MB/s account data, 8,300 updates/s, 400 ms slots). Costs: 66.6 MB/s and 143.7 MB/s. 8 shards (1 shard adds under 7 %):

| budget | segment | usable | all under 16 KiB | all over 16 KiB |
|---|---|---|---|---|
| 1 GiB | 4 MiB | 960 MiB | 15.1 s, 38 slots | 7.0 s, 18 slots |
| 2 GiB | 8 MiB | 1,920 MiB | 30.2 s, 76 slots | 14.0 s, 35 slots |
| 4 GiB | 16 MiB | 3,840 MiB | 60.5 s, 151 slots | 28.0 s, 70 slots |
| 8 GiB | 32 MiB | 7,680 MiB | 120.9 s, 302 slots | 56.0 s, 140 slots |
| 10 GiB (default) | 32 MiB | 9,728 MiB | 153.2 s, 383 slots | 71.0 s, 177 slots |

The default keeps at least 150 slots (the geyser plugin's replay depth) for any size mix. Check `hydrant_retained_slots` for the real window. Lower the budget for mostly small updates.

**Memory.** Retained bytes stay within `pool x segment` (≤ budget) while pinned large buffers, one open segment and one draft fit in `usable`. The writer sheds history rather than exceed it. Exceptions:

- A draft built when nothing can be shed: at most `lanes x 11 MiB`, only near the minimum budget.
- Large buffers a stalled HTTP/2 stream holds after its segment was reaped: at most two per stream (11 MiB each) for at most two ticks, until the stalled-stream reset.

## Metrics

`GET /metrics`, Prometheus text, totals. HTTP/1.1, one exchange per connection, 5 s for the whole exchange. Each exchange has its own thread, so a slow client delays no other scrape. At most 8 run at once, and a connection beyond them is closed unanswered. The listener closes when shutdown is signalled (a capture that ends without a signal leaves the port open until exit), so a stopping server's last values are in the [final report](#final-report).

| series | type | meaning |
|---|---|---|
| `hydrant_events_total`, `hydrant_event_bytes_total` | counter | Updates and wire bytes appended. |
| `hydrant_gaps_total{cause}` | counter | Gap records by cause (below). |
| `hydrant_lost_accounts_total` | counter | Lost accounts, from causes that know a count. |
| `hydrant_rejected_cells` | gauge | Cells not published because the ring was full, this attachment. |
| `hydrant_retained_records`, `hydrant_retained_bytes` | gauge | Journal contents, including spare, in-flight and reader-pinned buffers and segments. |
| `hydrant_oldest_slot` | gauge | Oldest fully replayable slot (`SubscribeReplayInfo.first_available`). 0 before the first update. |
| `hydrant_retained_slots` | gauge | Newest slot minus oldest, plus one. x 0.4 s for seconds (no wall-clock times are stored). |
| `hydrant_subscribers_active`, `hydrant_open_connections` | gauge | Open subscriptions, connections. |
| `hydrant_subscribers_joined_total` | counter | Joined subscriptions. |
| `hydrant_dropped_connections_total` | counter | Accepted connections dropped before being served. |
| `hydrant_rejected_owner_updates_total` | counter | Updates dropped by `--reject-owners`. |
| `hydrant_lagged_closes_total` | counter | Sessions closed because the journal evicted what they needed. |
| `hydrant_stalled_resets_total` | counter | Streams reset because they were behind the window and not polled for a tick. |
| `hydrant_session_closes_total{reason}` | counter | Session closes by reason (below). |
| `hydrant_authorized_total`, `hydrant_unauthorized_total` | counter | `Subscribe`, `Ping`, `SubscribeReplayInfo`, `GetVersion` requests with or without the right `--x-token`. Zero without the flag. |
| `hydrant_version{package,version,proto,solana,git,rustc,buildts}` | gauge | Always 1. `GetVersion` values as labels. |

Gap causes:

- `torn`: update read without its head, with a cell missing, or with a cell not cut as the publisher cuts it (every cell full but the last, the last not empty), or a large update the shared journal had no free slot for. One per update.
- `reconnected`: ring replaced.
- `dropped`: refused or overwritten by the ring while attached. Counted when the lane next publishes.
- `missed_before_attach`: published before the reader joined. Also reported by the first update of a lane after a reconnect: the exact count for a publisher that went on across it, everything it published before for a new one.
- `publisher_gone`, `abandoned`.

Close reasons: `gap`, `lagged`, `overrun`, `incomplete`, `shutdown`, `source_exhausted`, `client` (left while streaming), `stalled` (evicted, stream reset). Each close also logs `session closed peer <addr> reason <reason>`. The shard thread only queues the line: a `hydrant-log` thread writes it, so a stopped terminal or a full pipe never blocks a shard. Up to 1024 lines wait. Further ones are dropped and counted, and the next line written is preceded by `log: dropped <n> lines` on stderr. The `--subscription-limit log` line and the certificate reload line go the same way.

### Per subscriber

`subscriber` = the `--max-subscriptions` key: the peer IP, or `x-subscription-id` with `--trust-subscription-id`.

| series | type | meaning |
|---|---|---|
| `hydrant_subscriber_messages_total{subscriber}` | counter | Messages framed (plugin: `message_sent_count`). |
| `hydrant_subscriber_bytes_total{subscriber}` | counter | gRPC bytes sent, 5-byte prefix included, compressed size under gzip/zstd (plugin: `service_outbound_bytes`). |
| `hydrant_subscriber_streams{subscriber}` | gauge | Open streams. |
| `hydrant_closed_subscribers_messages_total`, `hydrant_closed_subscribers_bytes_total` | counter | Same counts, summed, for subscribers with no open stream, and for those without a row. |

- Streams report at each ping (10 s) and at end, so values lag by up to 10 s. Bytes trail messages by up to one unflushed chunk.
- Rows exist while the subscriber has an open stream (zero until its first ping). When its last stream ends, they fold into `hydrant_closed_subscribers_*`, scraped or not. At most 1024 subscribers have a row at once, and the streams of any further one count straight into `hydrant_closed_subscribers_*`. Client-chosen ids cannot grow cardinality.
- A reconnecting subscriber starts from zero. `rate()` handles it.
- Labels are escaped (backslash, quote, newline) and cut at 128 bytes. Ids equal in the first 128 bytes share a row.

### RDMA

With `--rdma`, read from the exporter at each scrape. They follow `hydrant_rdma::Snapshot`.

| series | type | meaning |
|---|---|---|
| `hydrant_rdma_readers` | gauge | Readers being served, at the head and from a slot. |
| `hydrant_rdma_events_total` | counter | Updates staged for readers: once for all readers at the head, once more for each reader from a slot. None while no reader is connected. |
| `hydrant_rdma_bytes_total` | counter | Bytes posted to the readers' rings, framing included, summed over readers. |
| `hydrant_rdma_lapped_total` | counter | Times a reader fell a whole ring behind. |
| `hydrant_rdma_dropped_total` | counter | Readers the exporter cut: a failed write, no acknowledgement, or a bad consumed count. Not those that closed their own connection. |
| `hydrant_rdma_seats`, `hydrant_rdma_replacing` | gauge | Seats taken by readers from a slot, and those a seek is replacing. |
| `hydrant_rdma_stagings`, `hydrant_rdma_staging_bytes` | gauge | Staging buffers pinned for readers from a slot, and their bytes. |
| `hydrant_rdma_busy_total` | counter | Readers refused because every seat was taken. |
| `hydrant_rdma_contested_total` | counter | Callers refused because another connection was already replacing the reader whose token they showed. |

The seat series are up to 20 ms old.

## Final report

On exit: `ServeReport { pump: PumpReport { .. }, shards: [ShardReport { .. }, ..] }`.

- **PumpReport:** `events`, `bytes` appended. `by_cause` gap records, in `hydrant_gaps_total` order (`torn`, `reconnected`, `dropped`, `missed_before_attach`, `publisher_gone`, `abandoned`). `lost` accounts. `rejected_cells`.
- **ShardReport:** `routed` events (read by the shard and matched against its sessions' filters, whether or not any matched). `overruns` (journal overran the cursor). `gaps` seen. `lagged` closes. `evicted` stalled-stream resets. `replaced` subscriptions (a stream's first subscribing request counts, since it opens with an empty one; a request refused for its `from_slot` does not).
- A dormant shard reads no record, so its `routed`, `overruns` and `gaps` stay zero.
- **rdma:** with `--rdma`, a second line `rdma: Snapshot { .. }` holds the exporter's counts, named as the [`hydrant_rdma_*` series](#rdma). `readers` is 0 once the exporter stopped.
