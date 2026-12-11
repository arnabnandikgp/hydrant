# rdma-hydrant

rdma-hydrant lets a reader on another machine follow a shared hydrant journal. An exporter next to the journal follows it and pushes every event into a ring in the reader's memory with one-sided RDMA writes. The reader spins on that ring the way a same-machine follower spins on its mapping, and never sends a request across the network.

## Features

- An exporter runs next to the process that shares the journal. It needs no change to that process.
- A remote reader is a `hydrant::Subscriber` over a `Remote`, with the same calls as a same-machine subscriber.
- A reader can start from a slot the journal still holds.
- One exporter serves any number of readers from one thread and one copy of each event. A slow reader is lapped and told where it resumes; it never holds the others back.
- A reader learns that the exporter or the serving process has gone.

## Requirements

- Linux only. On other platforms every call returns `Unsupported`.
- An RDMA NIC that speaks RoCE v2 on both machines, and `libibverbs.so.1` at run time.

## Usage

Share the journal with `Pumped::shared`, then export it on the address of the RDMA interface:

```rust
use {hydrant::Pumped, rdma_hydrant::{Exporter, Pace}};

let _pumped = Pumped::shared::<Message>(Path::new("/tmp/events"), Path::new("/tmp/share"))?;
Exporter::<Message>::bind(Path::new("/tmp/share"), "192.168.1.5:9100")?.serve(Pace::Spinning)?;
```

`Pace::Spinning` keeps a core busy for the lowest latency. `Pace::Parking` spins for 12 µs after the last event, then sleeps until the journal moves. Take `stopper()` and `counters()` before `serve` to stop the exporter from another thread and to read how many readers, events, bytes, laps and drops it has seen. Receive it on another machine:

```rust
use {hydrant::{Received, Subscriber}, rdma_hydrant::Remote};

let mut subscriber = Subscriber::over(Remote::<Message>::connect("192.168.1.5:9100")?);
loop {
    match subscriber.next() {
        Received::Event { header, payload } => println!("{} {}", header.id, payload.len()),
        Received::Idle => subscriber.park(),
        Received::Ended => break,
        _ => {}
    }
}
```

`Message` is a `#[repr(C)]` `hydrant::Event` that is also `Plain`. `seek`, from `hydrant::journal::Source`, moves a `Remote` to a slot as it moves a same-machine follower. It opens a new connection at the slot and switches to it only once that connection is up. When the journal no longer holds the slot, or the new connection fails, `seek` returns `Incomplete` and the `Remote` reads on where it was, with no event skipped. `Remote::seek_to` does the same and says why it failed: `SeekError::Incomplete` when the slot is no longer held, `SeekError::Busy` when the exporter has no seat free for one more reader that starts from a slot, and `SeekError::Failed` for anything else. A busy exporter is worth another try, because a seat frees when such a reader leaves. `solana_hydrant::Receiver::over(Remote::connect(addr)?)` reads accounts the same way, and its `seek` works as on the same machine.

The reader `connect` returns copies each payload out of its ring. `unsafe { Remote::connect_trusting(addr) }` lends the payload straight from the ring instead, with no copy. It is `unsafe` because the payload stays intact only while the exporter keeps its promise never to write over bytes the reader has not consumed.

To admit only readers that hold a shared secret, give the same `Secret` to both sides:

```rust
let secret = Secret::from_file("/etc/hydrant/rdma.secret")?;
Exporter::<Message>::binding(Path::new("/tmp/share")).secret(&secret).bind("192.168.1.5:9100")?.serve(Pace::Spinning)?;
let remote = Remote::<Message>::dialing("192.168.1.5:9100").secret(&secret).connect()?;
```

The file holds 64 hex characters or 32 raw bytes. `bind` and `connect` are the same builders without a secret, and `connect_trusting` is `dialing` with the unsafe `trusting()`.

[`examples/rdma`](../examples/rdma) shares a stream of messages, exports it and prints it on another machine. Both example exporters park unless given `spin` after the address:

```
cargo run --release --example rdma -- publish /tmp/events
cargo run --release --example rdma -- serve /tmp/events /tmp/share 192.168.1.5:9100
cargo run --release --example rdma -- receive 192.168.1.5:9100
```

Both examples take `--secret-file PATH` on the exporting and the receiving command.

[`solana-hydrant/examples/rdma.rs`](../solana-hydrant/examples/rdma.rs) exports the journal of a running `solana-hydrant` daemon and prints its accounts on another machine:

```
cargo run --release -p solana-hydrant --example rdma -- export /tmp/share 192.168.1.5:9100
cargo run --release -p solana-hydrant --example rdma -- receive 192.168.1.5:9100 [SLOT]
```

## How it works

Each reader connects over TCP. The reader allocates a ring sized for the largest event the journal can carry and registers it with its NIC. A door thread runs every handshake and watches every reader's connection, and hands each new reader to one serving thread.

The serving thread follows the journal once. It copies each event once into one staging buffer, frames it, and seals it at both ends with the exporter's key and one global sequence, so every reader receives the same bytes. For each reader it then posts one RDMA write per batch from that staging buffer into the reader's ring, and a jump or a lap is one inline write of a single line. The reader delivers a frame only once both seals match, and trusts nothing it reads before that.

The reader keeps its consumed count at the start of the ring's memory. The exporter reads it with an RDMA read only when its own count says the ring may be full, so a reader that keeps up costs it nothing. A reader that falls a whole ring behind is lapped: it is skipped while it catches up, then told it was lapped and the journal position of the first event it receives next, and from there it follows the stream again. A reader that wants every event can `seek` back to where it was. The exporter never waits for a slow reader. It waits only for the NIC to finish a write it already posted before it reuses the staging that write reads. A reader that stops acknowledging is dropped after one acknowledgement timeout, and the others carry on.

All queue pairs share one completion queue that grows in blocks as readers arrive, and the consumed counts land in one array that also grows in blocks. Nothing else is kept per reader, and readers that start at the head are not capped. At most 32 readers that started from a slot are served at once, and one more is refused as busy; `Exporter::binding(dir).slot_readers(n)` sets another number. Each of them pins one staging buffer the size of its ring, which is the smallest power of two that holds two of the journal's largest events and at least 1 MiB: 32 seats pin 32 MiB for events up to 256 KiB and 512 MiB for events up to 4 MiB. A reader that already started from a slot takes a second seat while it seeks again, until its old connection is closed. At most 256 handshakes run at once, and a caller past that waits; `handshakes(n)` sets another number.

The TCP connection stays open for liveness: the reader treats its close as the exporter's end, and the exporter drops a reader whose connection closed. A stopped exporter sends every reader the end before it returns. It gives a reader that does not take the end about a second, then waits for the device to destroy every queue pair before it frees the memory they used. If the device has destroyed none for two seconds, it returns an error and leaves that memory mapped.

[`benches/latency`](benches/latency) measures the time from a publish to the end of the payload copy, same box and over RDMA, and `follow-many` attaches many readers to one exporter on a few threads.

## Performance

Measured on one machine, through the internal loopback of a Mellanox ConnectX-4 Lx (RoCE v2, MTU 1024): both ends sit on the same NIC, so the numbers contain the NIC and both processes but no cable, no switch and no second machine. Time runs from the publish to the reader holding the event, p50 / p99 / p99.9 in µs, one run of 330 s per row. One exporter with a spinning serving thread serves every reader.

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
- The default reader copies each payload out of its ring. `connect_trusting` lends it instead and is `unsafe` because it relies on the exporter.
- A child process does not inherit the reader's ring or the exporter's staging. A `fork` in the host process cannot move the pages the NIC uses, and a child that touches them faults.

## Security

Without a secret, anyone who can reach the exporter's port can attach and read the whole stream.

With a secret, each side sends a fresh random nonce, and each proves it holds the secret with an HMAC-SHA-256 over both nonces and every handshake field sent or received so far. An exporter refuses a reader that cannot prove it, and the reader reports `ConnectError::Unauthenticated`; a reader refuses an exporter that cannot prove it in the same way. The exporter answers a reader's first message with a fresh nonce and checks the reader's proof over both nonces before it attaches to the journal or creates a queue pair, so a peer without the secret, or one replaying a recorded handshake, costs it no RDMA resources; the check adds one round trip to connecting with a secret. A machine in the middle cannot change the endpoints, the ring shape, the landing addresses or any other handshake field without failing the proof. The key that seals each frame never crosses the network in clear: it is masked with a value both sides derive from the secret and the two nonces. The seals themselves travel with the data, so someone who watches the data path can still work the key out; it protects frames from being mistaken, not from being read.

The event data on the wire is never encrypted. RoCE carries it in clear and anyone who can watch the data path can read it, so keep the data path on a trusted network.

The default reader trusts nothing it reads from its ring before both seals of a frame match. `connect_trusting` also trusts the exporter never to write over bytes the reader has not consumed.

## Tests

`cargo test -p rdma-hydrant -- --include-ignored --test-threads=1` also runs the tests that need an RDMA device. They reach it through loopback, which picks the first active RoCE v2 port with an IPv4 address, in the order of the device names. Set `RDMA_HYDRANT_TEST_ADDR` to an address of this machine to run them on the device that carries it, for example a soft-RoCE one.

## License

Apache-2.0
