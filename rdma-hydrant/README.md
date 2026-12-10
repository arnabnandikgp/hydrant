# rdma-hydrant

rdma-hydrant lets a reader on another machine follow a shared hydrant journal. An exporter next to the journal follows it and pushes every event into a ring in the reader's memory with one-sided RDMA writes. The reader spins on that ring the way a same-machine follower spins on its mapping, and never sends a request across the network.

## Features

- An exporter runs next to the process that shares the journal. It needs no change to that process.
- A remote reader is a `hydrant::Subscriber` over a `Remote`, with the same calls as a same-machine subscriber.
- A reader can start from a slot the journal still holds.
- A slow reader holds its exporter back instead of losing events; the journal laps the exporter as it would lap a slow local follower.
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

`Pace::Spinning` keeps a core busy for the lowest latency. `Pace::Parking` spins for 12 µs after the last event, then sleeps until the journal moves. Receive it on another machine:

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

`Message` is a `#[repr(C)]` `hydrant::Event` that is also `Plain`. `seek`, from `hydrant::journal::Source`, moves a `Remote` to a slot as it moves a same-machine follower. It opens a new connection at the slot and switches to it only once that connection is up. When the journal no longer holds the slot, or the new connection fails, `seek` returns `Incomplete` and the `Remote` reads on where it was, with no event skipped. `solana_hydrant::Receiver::over(Remote::connect(addr)?)` reads accounts the same way, and its `seek` works as on the same machine.

[`examples/rdma`](../examples/rdma) shares a stream of messages, exports it and prints it on another machine. Both example exporters park unless given `spin` after the address:

```
cargo run --release --example rdma -- publish /tmp/events
cargo run --release --example rdma -- serve /tmp/events /tmp/share 192.168.1.5:9100
cargo run --release --example rdma -- receive 192.168.1.5:9100
```

[`solana-hydrant/examples/rdma.rs`](../solana-hydrant/examples/rdma.rs) exports the journal of a running `solana-hydrant` daemon and prints its accounts on another machine:

```
cargo run --release -p solana-hydrant --example rdma -- export /tmp/share 192.168.1.5:9100
cargo run --release -p solana-hydrant --example rdma -- receive 192.168.1.5:9100 [SLOT]
```

## How it works

Each reader connects over TCP. The exporter attaches a follower to the shared journal for it, and the reader allocates a ring sized for the largest event the journal can carry and registers it with its NIC. From then on the exporter copies events from its follower into a staging buffer, frames them, and writes them into the reader's ring with RDMA writes: each frame goes out as soon as it is staged, and a large frame goes out in pieces while it is still being copied. Each frame carries a seal at both ends, derived from a key the reader chose, so the reader delivers a frame only once all of it has landed.

The reader keeps its consumed count at the start of the ring's memory. The exporter reads that count with an RDMA read only when its own count says the ring may be full, so a reader that keeps up costs it nothing.

The TCP connection stays open for liveness: the reader treats its close as the exporter's end, and the exporter drops a reader whose connection closed.

[`benches/latency`](benches/latency) measures the time from a publish to the end of the payload copy, same box and over RDMA.

## Performance

Measured on one machine, through the internal loopback of a Mellanox ConnectX-4 Lx (RoCE v2, MTU 1024): both queue pairs sit on the same NIC, so the numbers contain the NIC and both processes but no cable, no switch and no second machine. The load has the shape of Solana mainnet account updates: about 9,300 a second in bursts, 6 KB on average, about 25 a second near 1 MB. Time runs from the publish to the reader holding the event, in microseconds, in steady state, one run of 330 s per row.

| Reader | p50 | p99 | p99.9 |
|---|---|---|---|
| Same machine, shared memory | 6.2 | 26 | 360 |
| RDMA, exporter spinning | 10.5 | 98 | 549 |
| RDMA, exporter parking | 12.6 | 99 | 529 |
| RDMA, two readers, exporters spinning | 11.8 | 278 | 711 |

One write of a 4 KiB frame is visible to the reader 1.9 µs after it is posted. A 1 MB event takes about 270 µs to cross this NIC, and the events behind it wait: that sets the p99. Two readers share the NIC, so a large event takes each of them longer.

## What to know

- The listen address must be a concrete local address of the RDMA interface, not `0.0.0.0`. The exporter finds the NIC from it.
- Each reader gets its own exporter thread, which owns the reader's queue pair, follower and two staging buffers.
- `park` on a remote reader spins for up to 20 ms instead of sleeping, because nothing wakes a reader when its ring is written, so a reader holds its core either way.
- Anyone who can connect to the exporter's address can read the whole stream. There is no authentication and no encryption: use it on a trusted network.
- The reader trusts the exporter it connects to: the exporter writes straight into the reader's memory, so a faulty exporter can corrupt what the reader is reading.

## License

Apache-2.0
