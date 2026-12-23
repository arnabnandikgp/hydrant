# hydrant-rdma

![hydrant-rdma: an exporter copies each event once into staging and RDMA-writes it into every reader's landing ring; the reader spins on its own memory](docs/overview.svg)

The exporter copies each event once into a staging buffer and writes it with one-sided RDMA into a ring each reader registered with its NIC. The reader spins on that ring and checks each frame's seals and checksum. The exporter reads back each reader's consumed count. TCP carries only the handshake and the liveness check.

hydrant-rdma lets a reader on another machine follow a shared hydrant journal. An exporter next to the journal follows it and pushes every event into a ring in the reader's memory with one-sided RDMA writes. The reader spins on that ring the way a same-machine follower spins on its mapping, and never sends a request across the network.

## Features

- An exporter runs next to the process that shares the journal. It needs no change to that process.
- A remote reader is a `hydrant::Subscriber` over a `Remote`, with the same calls as a same-machine subscriber.
- A reader can start from a slot the journal still holds.
- One exporter serves any number of readers from one thread and one copy of each event. A slow reader is lapped and told where it resumes; it never holds the others back.
- A reader learns that the exporter or the serving process has gone.

## Requirements

- Linux only. On other platforms the crate builds, and `bind` and `connect` return `Unsupported`.
- An RDMA NIC that speaks RoCE v2 on both machines.
- `libibverbs.so.1` on the machines that export or read, the package `libibverbs1` on Debian and Ubuntu (`rdma-core` elsewhere). The crate opens it at run time, when an exporter binds or a reader connects, and needs it not to build: a binary that holds the crate starts without it, and only those calls fail, with an error that names the library.

## Usage

Share the journal with `Pumped::shared`, then export it on the address of the RDMA interface:

```rust
use {hydrant::Pumped, hydrant_rdma::{Exporter, Pace}};

let _pumped = Pumped::shared::<Message>(Path::new("/tmp/events"), Path::new("/tmp/share"))?;
Exporter::<Message>::bind(Path::new("/tmp/share"), "192.168.1.5:9300")?.serve(Pace::Spinning)?;
```

`Pace::Spinning` keeps a core busy for the lowest latency. `Pace::Parking` spins for 12 µs after the last event, then sleeps until the journal moves, but never while the device owes it a write to a reader or the read of how much a reader whose ring is full consumed. Take `stopper()` and `counters()` before `serve` to stop the exporter from another thread and to read what it counts. `stop_listening()` on the stopper closes the listener alone, within 20 ms, and serves the readers already admitted on: a process handing its readers to a successor calls it so the successor can bind the address while the readers take the end of the journal. `finish()` closes the listener too, and stops the exporter once every reader took what its journal holds through its end, or after about a second: the owner of the journal calls it once it closed the journal, so the readers miss nothing it wrote. `stop()` sends the readers the end at once, after the event being staged. The counts: the `readers` it serves now, the `events` it staged, the `bytes` it posted summed over the readers, and the readers it `lapped` and `dropped`. An event counts once for all the readers at the head together and once more for each reader that started from a slot and is sent it, and none counts while no reader is served. The same snapshot shows the seats of the readers that started from a slot: `seats` taken, `replacing` for the seated readers a seek is replacing right now, `stagings` and `staging_bytes` for the staging buffers those readers pin, `busy` for the callers refused since the start because every seat was taken, and `contested` for the callers refused because another connection was already replacing the reader whose token they showed. The door thread keeps these, off the path of the events, and they are at most 20 ms old. Receive it on another machine:

```rust
use {hydrant::{Received, Subscriber}, hydrant_rdma::Remote};

let mut subscriber = Subscriber::over(Remote::<Message>::connect("192.168.1.5:9300")?);
loop {
    match subscriber.next() {
        Received::Event { header, payload } => println!("{} {}", header.id, payload.len()),
        Received::Idle => subscriber.park(),
        Received::Ended => break,
        _ => {}
    }
}
```

`Message` is a `#[repr(C)]` `hydrant::Event` that is also `Plain`. `seek`, from `hydrant::journal::Source`, moves a `Remote` to a slot as it moves a same-machine follower. It opens a new connection at the slot and switches to it only once that connection is up. When the journal no longer holds the slot, or the new connection fails, `seek` returns `Incomplete` and the `Remote` reads on where it was, with no event skipped. `Remote::seek_to` does the same and says why it failed: `SeekError::Incomplete` when the slot is no longer held, `SeekError::Busy` when the exporter has no seat free for one more reader that starts from a slot, `SeekError::Contested` when another connection is replacing this reader on its seat, `SeekError::Reshared` when the exporter follows another journal than the one this reader was admitted to, and `SeekError::Failed` for anything else. A busy exporter is worth another try, because a seat frees when such a reader leaves. A `Remote` that already started from a slot keeps its seat when it seeks again: the exporter gave it a token with the seat, the new connection shows it and sits on the same seat, so a full exporter does not refuse it. A seek that follows another at once finds the exporter still destroying the queue pair of the earlier connection, which takes it a few milliseconds. The exporter says so, and `seek_to` sleeps 2 ms and asks again, for up to 500 ms, before it reports the exporter busy. So `SeekError::Busy` means there is no seat, not that the caller should have waited. `seek_to` does not wait when the seat cannot take the new connection because another one is replacing this reader on it. `seek_to` borrows the `Remote` mutably, so that other connection is not the reader's own: someone else showed the reader's token. Waiting cannot help, and the exporter says so with a verdict of its own. `seek_to` returns `SeekError::Contested` at once, and the `Remote` reads on until the exporter cuts it. With a secret this takes another holder of the secret. Without one it means the token is known to someone who can call from the reader's address: connect again for a fresh seat, and set a secret. A journal carries a generation, a word drawn once when it is made, and the exporter tells it to every reader it admits: `Remote::generation()`. A seek names it, and the exporter moves the reader only inside that journal. When the daemon has shared another journal in the directory since, of the same shape or not, `seek_to` returns `SeekError::Reshared` and the `Remote` reads on where it was, to the end of its journal; a reader that then connects again is given the new generation, and knows by it that no position it kept belongs to the journal it now reads. `hydrant_solana::Receiver::over(Remote::connect(addr)?)` reads accounts the same way, and its `seek` works as on the same machine.

The reader `connect` returns copies each frame out of its ring once, into a buffer of its own, and lends the payload from there. `unsafe { Remote::connect_trusting(addr) }` lends the payload straight from the ring instead, with no copy. It is `unsafe` because the caller promises that nothing writes a byte of an event's frame from the moment the reader delivers it until the reader is next borrowed mutably: the exporter is a correct exporter of this crate, and no one on the data path forges RoCE packets. If that is broken, bytes change under a live shared slice, which is undefined behaviour and not merely a wrong payload.

To admit only readers that hold a shared secret, give the same `Secret` to both sides:

```rust
let secret = Secret::from_file("/etc/hydrant/rdma.secret")?;
Exporter::<Message>::binding(Path::new("/tmp/share")).secret(&secret).bind("192.168.1.5:9300")?.serve(Pace::Spinning)?;
let remote = Remote::<Message>::dialing("192.168.1.5:9300").secret(&secret).connect()?;
```

The file holds 64 hex characters or 32 raw bytes. `bind` and `connect` are the same builders without a secret, and `connect_trusting` is `dialing` with the unsafe `trusting()`.

[`hydrant/examples/rdma`](../hydrant/examples/rdma) shares a stream of messages, exports it and prints it on another machine. Both example exporters park unless given `spin` after the address:

```
cargo run --release -p hydrant --example rdma -- publish /tmp/events
cargo run --release -p hydrant --example rdma -- serve /tmp/events /tmp/share 192.168.1.5:9300
cargo run --release -p hydrant --example rdma -- receive 192.168.1.5:9300
```

Both examples take `--secret-file PATH` on the exporting and the receiving command.

The `hydrant-solana` daemon runs this exporter itself: start it with `--shared-ring DIR --rdma ADDR` ([running the daemon](../hydrant-solana/docs/running.md#exporting-over-rdma)). [`hydrant-solana/examples/rdma.rs`](../hydrant-solana/examples/rdma.rs) prints its accounts on another machine, and its `export` is the same exporter as a program of its own:

```
cargo run --release -p hydrant-solana --example rdma -- receive 192.168.1.5:9300 [SLOT]
```

## How it works

Diagrams, one mechanism each:

- [Handshake](docs/handshake.svg): version 12 over TCP, then the first RDMA write.
- [Frame and ring](docs/frame-and-ring.svg): 64-byte lines, seals, checksum, and how the ring wraps.
- [Flow control and lapping](docs/lapping-and-flow-control.svg): free room, the consumed count, and a lapped reader.
- [Head and slot readers](docs/head-vs-slot-readers.svg): one shared fan-out at the head, a seat per slot reader.
- [Exporter lifecycle](docs/exporter-lifecycle.svg): door, serving and reaper threads, and how a stop ends them.
- [Reader read path](docs/reader-read-path.svg): when a frame is delivered, and when the exporter is gone.

Each reader connects over TCP. The reader allocates a ring sized for the largest event the journal can carry, which follows from the journal's largest update and not from its budget, and registers it with its NIC. An event larger than the journal said it carries is not sent: the readers receive a gap that resumes past its position. A door thread runs every handshake and watches every reader's connection, and hands each new reader to one serving thread. A reader at the head joins the readers already there only while they follow the journal of the generation it was admitted to; when the directory holds another by then, the earlier readers are sent the end of theirs and the newcomer follows its own.

The serving thread follows the journal once. It copies each event once into one staging buffer, frames it, and seals it at both ends with the exporter's key and one global sequence, so every reader receives the same bytes. For each reader it then posts one RDMA write per batch from that staging buffer into the reader's ring, and a jump or a lap is one inline write of a single line.

A frame is a whole number of 64-byte lines: a seal and a header, the body, then a 64-bit checksum and the seal again in its last 16 bytes. The seal is a mix of the key and the frame's sequence, different for every frame. The checksum is keyed too and covers every byte of the frame; the exporter computes it over each chunk right after copying it. The reader delivers a frame only once both seals and the checksum match, and trusts nothing it reads before that. As it consumes a line it zeroes the two words that can hold a seal, the first and the last, so a seal left by an earlier lap never ends a later frame.

A matching tail seal means the exporter sent the whole frame. If the checksum does not match yet, a write to the middle of the frame is still on its way, which can happen on a network or a bus that places packets out of order. The reader then reports nothing new and checks again on a later call, at least 10 µs on. If the checksum still does not match after one second, the reader ends the stream as gone.

The reader keeps its consumed count in a line of its own ahead of the ring. The exporter reads it with an RDMA read only when its own count says less than half of the ring is free, so a reader that keeps up costs it about one read for every half ring it is sent. A reader that falls a whole ring behind is lapped: it is skipped while it catches up, then told it was lapped and the journal position of the first event it receives next, and from there it follows the stream again. A reader that wants every event can `seek` back to where it was. The exporter never waits for a slow reader. It waits only for the NIC to finish a write it already posted before it reuses the staging that write reads. A reader that stops acknowledging is dropped after one acknowledgement timeout, and the others carry on. A reader that reports more consumed than it was sent whole is dropped too.

The queue pairs of the readers at the head share one completion queue that grows in blocks as readers arrive, and their consumed counts land in one array that also grows in blocks. Nothing else is kept per reader, and readers that start at the head are not capped. At most 32 readers that started from a slot are served at once, and one more is refused as busy; `Exporter::binding(dir).slot_readers(n)` sets another number. Each of them has a completion queue of its own and pins one staging buffer the size of its ring, which is the smallest power of two that holds two of the journal's largest events and at least 1 MiB. The largest event is the journal's largest update plus 16 KiB, rounded up to a power of two, at every budget: a largest update of 10 MiB makes events of at most 16 MiB and a ring of 64 MiB. So 32 seats pin 32 MiB for largest updates up to 240 KiB and 2 GiB for largest updates up to 10 MiB. A seat pins a second staging buffer while its reader seeks again, and never a third. Both are pinned from the moment the new connection is up until the old one is closed and its queue pair destroyed. `Remote` closes the old connection at once, the exporter cuts one still open after 10 s, or after what `replaced_within(duration)` sets, and the queue pair goes a few milliseconds later. So the most 32 seats can pin is twice the figures above, when every reader seeks at the same moment. A handshake in flight pins a queue pair and no staging. At most 256 handshakes run at once, and a caller past that waits; `handshakes(n)` sets another number.

The TCP connection stays open for liveness: the reader treats its close as the exporter's end, and the exporter drops a reader whose connection closed. A stopped exporter sends every reader the end before it returns. It gives a reader that does not take the end about a second, then waits for the device to destroy every queue pair before it frees the memory they used. If the device has destroyed none for two seconds, it returns an error and leaves that memory mapped.

[`benches/latency`](benches/latency) measures the time from a publish to the end of the payload copy, same box and over RDMA. The daemon stamps an event before it writes it into the journal, and takes payloads in rotation from 512 MiB of memory (`--source-mib`) so the write copies bytes that are not cached. `follow-many` attaches many readers to one exporter on a few threads. Its readers are the ones `connect` returns, which copy every frame out of their rings once. With `--metadata-only` they are `connect_trusting` readers that sum each frame where it landed and read only its metadata. Its output line says which.

## Performance

Measured on one machine, an AMD Ryzen 9 9950X (16 cores, 32 threads) on Linux 6.8.0-147-generic, through the internal loopback of a Mellanox ConnectX-4 Lx (RoCE v2, MTU 1024): both ends sit on the same NIC, so the numbers contain the NIC and both processes but no cable, no switch and no second machine. hydrant at commit 6289f25, 2026-12-23; against the measurement at c4582e2 of 2026-12-18 the RDMA rows are 0.1 to 0.9 µs lower at p50 up to 16 readers, since an update now reaches the journal sooner. Time runs from the publish to the reader holding the event, p50 / p99 / p99.9 in µs, the median of 3 runs (5 at 2 readers on the light load). One exporter with a spinning serving thread serves every reader. Every reader checks each frame's sum: the ones `connect` returns copy the frame once and check the copy, and `connect_trusting` readers check it where it landed. Every process of the mainnet-sized load is pinned to cores 8 to 15 and their siblings, and of the light load to cores 0 to 7 and theirs, in the same layout: the exporter to one core, the two measured readers to one core each, the other readers to two cores, or five from 256 readers. The [Solana measurements](../hydrant-solana/docs/benchmarks.md) give the full setup.

Solana mainnet-sized account updates: a synthetic load of 8,300 a second, evenly spaced, with the sizes of a mainnet capture, 7.6 KB on average and about 41 a second of 1 MiB:

| Readers | RDMA | Same machine, shared memory, spinning reader |
|---|---|---|
| 2 | 4.1 / 549 / 1,147 | 2.0 / 182 / 655 |
| 2, `connect_trusting` | 4.2 / 623 / 1,196 | |
| 16 | 6.3 / 8,913 / 15,598 | 2.2 / 197 / 631 |

A light load: the account updates of a local 3-node cluster driven by `bench-tps`, replayed at their recorded times, 812 events a second, 1.1 KB on average, in bursts of about 41:

| Readers | RDMA | Same machine, shared memory, spinning reader |
|---|---|---|
| 2 | 3.3 / 55 / 135 | 0.7 / 20 / 79 |
| 2, `connect_trusting` | 3.3 / 60 / 143 | |
| 16 | 7.1 / 348 / 414 | 0.8 / 32 / 80 |
| 256 | 532 / 6,226 / 6,947 | 0.8 / 28 / 1,212 |
| 1,000 | 2,392 / 37,749 / 46,662 | 0.8 / 29 / 81 |

- The p99.9 of the light load is the 49th slowest of 48,561 events and moves between runs: at 2 readers from 127 to 2,752 µs, and from 143 to 156 µs with `connect_trusting`.
- The exporter uses one core at every reader count, and pins 66 MB with 2 readers and 75 MB with 1,000. Nothing is allocated per reader beyond its queue pair.
- A default reader pins a landing ring of 64 MiB, sized for the 10 MiB largest Solana account at every journal budget. A process that may pin 16 GB, as on this machine, holds about 246 such readers, so the 256- and 1,000-reader rows spread their readers over processes of at most 200.
- Latency grows with readers because every reader's bytes cross the NIC, one reader after another. A burst of about 41 events is about 44 KB per reader, so one round is 11 MB at 256 readers and 44 MB at 1,000.
- [`benches/latency`](benches/latency) with one ring reader and one default RDMA reader of the same journal, at 9,300 events a second (70 % of 165 bytes, 20 % of 82, 8 % of 1,000, 1.9 % of 10,000 and 0.1 % of 1 MB) for 60 s, 3 runs at 6289f25: an event under 16 KiB reads 1.8 / 12.0 / 196 over RDMA and 0.1 / 3.7 / 57 through shared memory, and a 1 MB event 417 µs at the median over RDMA and 278 µs through shared memory. The events behind a 1 MB event wait for it to cross: that sets the p99 on the mainnet-sized load, 16 times over with 16 readers.
- Readers on other machines were not measured.

What each pass over a frame costs, in ns per frame, for a frame that is in no cache, the median of 3 runs of `HYDRANT_RDMA_MEASURE=1 taskset -c 5 cargo test -p hydrant-rdma --release --lib passes -- --ignored --nocapture` at 6289f25 (each run reports the median of 7):

| Pass | 1 KiB | 64 KiB | 1 MiB |
|---|---|---|---|
| reader from `connect`: one copy summed as it goes, payload lent from the copy | 31 | 2,016 | 28,112 |
| reader from `connect_trusting`: the sum where the frame landed | 26 | 1,614 | 25,771 |
| a plain copy, no sum, for comparison | 35 | 1,653 | 24,767 |
| exporter: the payload copied into staging and summed a chunk at a time | 50 | 2,935 | 47,560 |
| exporter: a plain copy into staging, no sum, for comparison | 25 | 1,558 | 24,879 |

## What to know

- The listen address can be a concrete address of the RDMA interface or `0.0.0.0` and `::`. The exporter finds the NIC from the local address of each connection.
- One serving thread serves every reader, whatever their number. A reader that starts from a slot gets its own follower and staging buffer on that same thread for as long as it stays connected, so starting from a slot costs more than starting at the head.
- A slow reader is lapped instead of slowing the others, so a reader can miss events. `Next::Lapped` says where it resumes.
- `park` on a remote reader spins for up to 20 ms instead of sleeping, because nothing wakes a reader when its ring is written, so a reader holds its core either way.
- Without a secret, anyone who can connect to the exporter's address can read the whole stream. See [Security](#security).
- The reader trusts the exporter it connects to: the exporter writes straight into the reader's memory, so a faulty exporter can corrupt what the reader is reading.
- The default reader copies each frame out of its ring once, checks it there and lends the payload from that copy. `connect_trusting` lends from the ring itself and is `unsafe`: the caller vouches for the exporter and for the network to it, and a write over a lent frame is undefined behaviour.
- A child process does not inherit the reader's ring or the exporter's staging. A `fork` in the host process cannot move the pages the NIC uses, and a child that touches them faults.

## Security

Without a secret, anyone who can reach the exporter's port can attach and read the whole stream.

With a secret, each side sends a fresh random nonce, and each proves it holds the secret with an HMAC-SHA-256 over both nonces and every handshake field sent or received so far. An exporter refuses a reader that cannot prove it, and the reader reports `ConnectError::Unauthenticated`; a reader refuses an exporter that cannot prove it in the same way. The exporter answers a reader's first message with a fresh nonce and checks the reader's proof over both nonces before it attaches to the journal or creates a queue pair, so a peer without the secret, or one replaying a recorded handshake, costs it no RDMA resources; the check adds one round trip to connecting with a secret. A machine in the middle cannot change the endpoints, the ring shape, the journal's generation, the landing addresses or any other handshake field without failing the proof. The key that seals each frame never crosses the network in clear: in the handshake it is masked with a value both sides derive from the secret and the two nonces, and on the data path each seal is a one-to-one mix of the key and the frame's sequence, never the key itself. The mix is not a cipher. Someone who watches the data path and knows a frame's sequence can undo it and work the key out, and with the key can compute seals and checksums. The key, the seals and the checksum keep a frame from being mistaken for another or delivered half-landed. They do not keep it from being read, and they do not prove who wrote it.

The token a reader shows to keep its seat when it seeks is 32 random bytes, issued anew with every connection that starts from a slot. The exporter takes it for one replacement at a time, only from the address it was issued to, and only while the connection it was issued with is up. A wrong, stale or repeated token gets no seat from it and takes nothing from the reader that holds the seat. A token shown while another connection is replacing its reader is refused as contested and counted in `contested`, so both the reader, whose next seek fails at once with `SeekError::Contested`, and the operator learn that a token was shown twice. With a secret the token is one more handshake field under the proof, and the exporter looks at it only after the proof. Without a secret, someone who can watch a handshake and call from the reader's address can use its token once to take its seat, and the exporter then cuts that reader's connection after 10 s.

The event data on the wire is never encrypted. RoCE carries it in clear and anyone who can watch the data path can read it, so keep the data path on a trusted network.

Neither reader trusts anything it reads from its ring before both seals and the checksum of a frame match. The default reader copies the frame out of the ring and sums it in the same pass, checks that copy and delivers only from it, so a later write to the ring cannot change what it delivers. The copy is the reader's own memory, so it lends the payload from it in safe code and a subscriber parses it without copying it again. `connect_trusting` lends the bytes in the ring instead, after the same check, so it also trusts the exporter, and the network between them, never to write over a frame the reader has not released. If that happens the lent bytes change under the caller, which is undefined behaviour in Rust, and that is why it is `unsafe`.

## Tests

`cargo test -p hydrant-rdma -- --include-ignored --test-threads=1` also runs the tests that need an RDMA device. They reach it through loopback, which picks the first active RoCE v2 port with an IPv4 address, in the order of the device names. Set `HYDRANT_RDMA_TEST_ADDR` to an address of this machine to run them on the device that carries it, for example a soft-RoCE one.

## License

Apache-2.0
