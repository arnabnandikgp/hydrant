# rdma-hydrant

rdma-hydrant lets a reader on another machine follow a shared hydrant journal. An exporter next to the journal follows it and pushes every event into a ring in the reader's memory with one-sided RDMA writes. The reader spins on that ring the way a same-machine follower spins on its mapping, and never sends a request across the network.

## Features

- An exporter runs next to the process that shares the journal. It needs no change to that process.
- A remote reader is a `hydrant::Subscriber` over a `Remote`, with the same calls as a same-machine subscriber.
- A reader can start from a slot the journal still holds.
- One exporter serves any number of readers from one thread and one copy of each event. A slow reader is lapped and told where it resumes; it never holds the others back.
- A reader learns that the exporter or the serving process has gone.

## Requirements

- Linux only. On other platforms the crate builds, and `bind` and `connect` return `Unsupported`.
- An RDMA NIC that speaks RoCE v2 on both machines.
- `libibverbs.so.1`, to build and to run: a binary that uses the crate links against it. It is the package `libibverbs1` on Debian and Ubuntu.

## Usage

Share the journal with `Pumped::shared`, then export it on the address of the RDMA interface:

```rust
use {hydrant::Pumped, rdma_hydrant::{Exporter, Pace}};

let _pumped = Pumped::shared::<Message>(Path::new("/tmp/events"), Path::new("/tmp/share"))?;
Exporter::<Message>::bind(Path::new("/tmp/share"), "192.168.1.5:9300")?.serve(Pace::Spinning)?;
```

`Pace::Spinning` keeps a core busy for the lowest latency. `Pace::Parking` spins for 12 µs after the last event, then sleeps until the journal moves. Take `stopper()` and `counters()` before `serve` to stop the exporter from another thread and to read what it counts: the `readers` it serves now, the `events` it staged, the `bytes` it posted summed over the readers, and the readers it `lapped` and `dropped`. An event counts once for all the readers at the head together and once more for each reader that started from a slot and is sent it, and none counts before the first reader connects. The same snapshot shows the seats of the readers that started from a slot: `seats` taken, `replacing` for the seated readers a seek is replacing right now, `stagings` and `staging_bytes` for the staging buffers those readers pin, `busy` for the callers refused since the start because every seat was taken, and `contested` for the callers refused because another connection was already replacing the reader whose token they showed. The door thread keeps these, off the path of the events, and they are at most 20 ms old. Receive it on another machine:

```rust
use {hydrant::{Received, Subscriber}, rdma_hydrant::Remote};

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

`Message` is a `#[repr(C)]` `hydrant::Event` that is also `Plain`. `seek`, from `hydrant::journal::Source`, moves a `Remote` to a slot as it moves a same-machine follower. It opens a new connection at the slot and switches to it only once that connection is up. When the journal no longer holds the slot, or the new connection fails, `seek` returns `Incomplete` and the `Remote` reads on where it was, with no event skipped. `Remote::seek_to` does the same and says why it failed: `SeekError::Incomplete` when the slot is no longer held, `SeekError::Busy` when the exporter has no seat free for one more reader that starts from a slot, `SeekError::Contested` when another connection is replacing this reader on its seat, `SeekError::Reshared` when the exporter follows another journal than the one this reader was admitted to, and `SeekError::Failed` for anything else. A busy exporter is worth another try, because a seat frees when such a reader leaves. A `Remote` that already started from a slot keeps its seat when it seeks again: the exporter gave it a token with the seat, the new connection shows it and sits on the same seat, so a full exporter does not refuse it. A seek that follows another at once finds the exporter still destroying the queue pair of the earlier connection, which takes it a few milliseconds. The exporter says so, and `seek_to` sleeps 2 ms and asks again, for up to 500 ms, before it reports the exporter busy. So `SeekError::Busy` means there is no seat, not that the caller should have waited. `seek_to` does not wait when the seat cannot take the new connection because another one is replacing this reader on it. `seek_to` borrows the `Remote` mutably, so that other connection is not the reader's own: someone else showed the reader's token. Waiting cannot help, and the exporter says so with a verdict of its own. `seek_to` returns `SeekError::Contested` at once, and the `Remote` reads on until the exporter cuts it. With a secret this takes another holder of the secret. Without one it means the token is known to someone who can call from the reader's address: connect again for a fresh seat, and set a secret. A journal carries a generation, a word drawn once when it is made, and the exporter tells it to every reader it admits: `Remote::generation()`. A seek names it, and the exporter moves the reader only inside that journal. When the daemon has shared another journal in the directory since, of the same shape or not, `seek_to` returns `SeekError::Reshared` and the `Remote` reads on where it was, to the end of its journal; a reader that then connects again is given the new generation, and knows by it that no position it kept belongs to the journal it now reads. `solana_hydrant::Receiver::over(Remote::connect(addr)?)` reads accounts the same way, and its `seek` works as on the same machine.

The reader `connect` returns copies each frame out of its ring once, into a buffer of its own, and lends the payload from there. `unsafe { Remote::connect_trusting(addr) }` lends the payload straight from the ring instead, with no copy. It is `unsafe` because the caller promises that nothing writes a byte of an event's frame from the moment the reader delivers it until the reader is next borrowed mutably: the exporter is a correct exporter of this crate, and no one on the data path forges RoCE packets. If that is broken, bytes change under a live shared slice, which is undefined behaviour and not merely a wrong payload.

To admit only readers that hold a shared secret, give the same `Secret` to both sides:

```rust
let secret = Secret::from_file("/etc/hydrant/rdma.secret")?;
Exporter::<Message>::binding(Path::new("/tmp/share")).secret(&secret).bind("192.168.1.5:9300")?.serve(Pace::Spinning)?;
let remote = Remote::<Message>::dialing("192.168.1.5:9300").secret(&secret).connect()?;
```

The file holds 64 hex characters or 32 raw bytes. `bind` and `connect` are the same builders without a secret, and `connect_trusting` is `dialing` with the unsafe `trusting()`.

[`examples/rdma`](../examples/rdma) shares a stream of messages, exports it and prints it on another machine. Both example exporters park unless given `spin` after the address:

```
cargo run --release --example rdma -- publish /tmp/events
cargo run --release --example rdma -- serve /tmp/events /tmp/share 192.168.1.5:9300
cargo run --release --example rdma -- receive 192.168.1.5:9300
```

Both examples take `--secret-file PATH` on the exporting and the receiving command.

[`solana-hydrant/examples/rdma.rs`](../solana-hydrant/examples/rdma.rs) exports the journal of a running `solana-hydrant` daemon and prints its accounts on another machine:

```
cargo run --release -p solana-hydrant --example solana-rdma -- export /tmp/share 192.168.1.5:9300
cargo run --release -p solana-hydrant --example solana-rdma -- receive 192.168.1.5:9300 [SLOT]
```

## How it works

Each reader connects over TCP. The reader allocates a ring sized for the largest event the journal can carry and registers it with its NIC. An event larger than the journal said it carries is not sent: the readers receive a gap that resumes past its position. A door thread runs every handshake and watches every reader's connection, and hands each new reader to one serving thread. A reader at the head joins the readers already there only while they follow the journal of the generation it was admitted to; when the directory holds another by then, the earlier readers are sent the end of theirs and the newcomer follows its own.

The serving thread follows the journal once. It copies each event once into one staging buffer, frames it, and seals it at both ends with the exporter's key and one global sequence, so every reader receives the same bytes. For each reader it then posts one RDMA write per batch from that staging buffer into the reader's ring, and a jump or a lap is one inline write of a single line.

A frame is a whole number of 64-byte lines: a seal and a header, the body, then a 64-bit checksum and the seal again in its last 16 bytes. The seal is a mix of the key and the frame's sequence, different for every frame. The checksum is keyed too and covers every byte of the frame; the exporter computes it over each chunk right after copying it. The reader delivers a frame only once both seals and the checksum match, and trusts nothing it reads before that. As it consumes a line it zeroes the two words that can hold a seal, the first and the last, so a seal left by an earlier lap never ends a later frame.

A matching tail seal means the exporter sent the whole frame. If the checksum does not match yet, a write to the middle of the frame is still on its way, which can happen on a network or a bus that places packets out of order. The reader then reports nothing new and checks again on a later call, at least 10 µs on. If the checksum still does not match after one second, the reader ends the stream as gone.

The reader keeps its consumed count in a line of its own ahead of the ring. The exporter reads it with an RDMA read only when its own count says less than half of the ring is free, so a reader that keeps up costs it about one read for every half ring it is sent. A reader that falls a whole ring behind is lapped: it is skipped while it catches up, then told it was lapped and the journal position of the first event it receives next, and from there it follows the stream again. A reader that wants every event can `seek` back to where it was. The exporter never waits for a slow reader. It waits only for the NIC to finish a write it already posted before it reuses the staging that write reads. A reader that stops acknowledging is dropped after one acknowledgement timeout, and the others carry on. A reader that reports more consumed than it was sent whole is dropped too.

The queue pairs of the readers at the head share one completion queue that grows in blocks as readers arrive, and their consumed counts land in one array that also grows in blocks. Nothing else is kept per reader, and readers that start at the head are not capped. At most 32 readers that started from a slot are served at once, and one more is refused as busy; `Exporter::binding(dir).slot_readers(n)` sets another number. Each of them has a completion queue of its own and pins one staging buffer the size of its ring, which is the smallest power of two that holds two of the journal's largest events and at least 1 MiB: 32 seats pin 32 MiB for events up to 256 KiB and 512 MiB for events up to 4 MiB. A seat pins a second staging buffer while its reader seeks again, and never a third. Both are pinned from the moment the new connection is up until the old one is closed and its queue pair destroyed. `Remote` closes the old connection at once, the exporter cuts one still open after 10 s, or after what `replaced_within(duration)` sets, and the queue pair goes a few milliseconds later. So the most 32 seats can pin is twice the figures above, when every reader seeks at the same moment. A handshake in flight pins a queue pair and no staging. At most 256 handshakes run at once, and a caller past that waits; `handshakes(n)` sets another number.

The TCP connection stays open for liveness: the reader treats its close as the exporter's end, and the exporter drops a reader whose connection closed. A stopped exporter sends every reader the end before it returns. It gives a reader that does not take the end about a second, then waits for the device to destroy every queue pair before it frees the memory they used. If the device has destroyed none for two seconds, it returns an error and leaves that memory mapped.

[`benches/latency`](benches/latency) measures the time from a publish to the end of the payload copy, same box and over RDMA. The daemon stamps an event before it writes it into the journal, and takes payloads in rotation from 512 MiB of memory (`--source-mib`) so the write copies bytes that are not cached. `follow-many` attaches many readers to one exporter on a few threads. Its readers are the ones `connect` returns, which copy every frame out of their rings once. With `--metadata-only` they are `connect_trusting` readers that sum each frame where it landed and read only its metadata. Its output line says which.

## Performance

Measured on one machine, through the internal loopback of a Mellanox ConnectX-4 Lx (RoCE v2, MTU 1024): both ends sit on the same NIC, so the numbers contain the NIC and both processes but no cable, no switch and no second machine. Time runs from the publish to the reader holding the event, p50 / p99 / p99.9 in µs, one run of 330 s per row. One exporter with a spinning serving thread serves every reader.

These tables were measured before a frame carried its checksum: the exporter summed nothing, and the default reader copied a payload out of its ring without summing it. They have not been measured again. What the sum costs was measured on its own. The default reader's one pass over a frame that is in no cache takes 32 ns / 2,053 ns / 29,063 ns at the median for 1 KiB / 64 KiB / 1 MiB, against 38 / 1,674 / 25,564 for the plain copy it replaced. The exporter's sum takes 21 µs for a 1 MB event. End to end through the same NIC with one reader, [`benches/latency`](benches/latency) read 1.8 µs at the median for an event under 16 KiB with and without the sum, about 12.7 µs against 11.8 at p99, and about 455 µs against 438 at the median for a 1 MB event. The two sides of that comparison were measured in different sessions.

Solana mainnet-shaped account updates (9,300 a second, 6 KB on average, about 25 a second near 1 MB):

| Readers | RDMA | Same machine, shared memory, spinning reader |
|---|---|---|
| 1 | 12.0 / 263 / 796 | 6.9 / 106 / 552 |
| 1, `connect_trusting` | 11.9 / 210 / 720 | |
| 16 | 30.1 / 4,240 / 6,673 | 7.2 / 125 / 592 |

A light load (940 events a second, 2.2 KB on average, in bursts of about five):

| Readers | RDMA | Same machine, shared memory, spinning reader |
|---|---|---|
| 2 | 17.4 / 35 / 196 | 10.5 / 20 / 177 |
| 16 | 30.6 / 83 / 159 | 10.7 / 20 / 120 |
| 256 | 227 / 957 / 1,189 | 10.7 / 20 / 123 |
| 1,000 | 841 / 3,831 / 5,353 | 11.0 / 21 / 119 |

- The exporter uses one core at every reader count, and pins 66 to 75 MB on the light load and 131 MB on the mainnet-shaped one. Nothing is allocated per reader beyond its queue pair.
- Latency grows with readers because every reader's bytes cross the NIC: while a write is outstanding the exporter moves 6.6 GB/s, and this NIC's loopback carries 6.4 to 6.5 GB/s. A burst of 12 KB to 1,000 readers is 12 MB, and a reader waits half of that on average.
- One write of a 4 KiB frame is visible to the reader 1.9 µs after it is posted. A 1 MB event takes about 270 µs to cross this NIC, and the events behind it wait: that sets the p99 on the mainnet-shaped load, 16 times over with 16 readers.
- Readers on other machines were not measured.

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

`cargo test -p rdma-hydrant -- --include-ignored --test-threads=1` also runs the tests that need an RDMA device. They reach it through loopback, which picks the first active RoCE v2 port with an IPv4 address, in the order of the device names. Set `RDMA_HYDRANT_TEST_ADDR` to an address of this machine to run them on the device that carries it, for example a soft-RoCE one.

## License

Apache-2.0
