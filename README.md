# hydrant

hydrant is a Rust library for streaming events from one process to many readers through shared memory.

A publisher writes each event once into a ring and never waits for a reader. A second process reads the ring into an in-memory journal and serves it to readers, over the network or to other processes on the same machine.

```
publisher threads -> ring (shared memory) -> pump -> journal -> readers
```

## Against the Solana geyser plugin

[`solana-hydrant`](solana-hydrant) serves a validator's account updates in place of the geyser plugin, three ways:

| Your reader is | Use | Against the geyser plugin |
|---|---|---|
| many clients, anywhere | **gRPC** | **3x lower p99** at 16 clients, **9x lower** at 1,000 |
| on the validator's machine | **shared ring** | **2x faster**: 8 µs against 17 µs |
| on another machine | **RDMA** | **1.4x faster**: 12 µs against 17 µs |

With any of the three, the validator spends **3.8x less time per update**: 216 ns against 826 ns.

With a single gRPC client the plugin's median is 2 µs ahead; hydrant's p99 is lower at every client count.

<details>
<summary>All the numbers</summary>

| | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 1 client, p50 / p99 | 17.2 / 320 µs | 19.4 / 203 µs | 8.1 / 121 µs | 11.9 / 206 µs |
| 16 clients, p50 / p99 | 41.6 / 6,125 µs | 27.6 / 2,036 µs | 12.6 / 322 µs | one reader per machine |
| 1,000 clients, p50 / p99 | 7.4 / 184 ms | 1.9 / 21 ms | | |
| validator thread, per update | 826 ns | 216 ns | 216 to 267 ns | 221 ns |
| serving CPU, 16 clients | 1.36 cores | 0.74 cores | 0.05 cores | 1 core per reader, 0.06 if the exporter parks |

- Same machine and same load for every column; latency runs from the validator's publish to the client.
- The 1 and 16 client rows are a synthetic Solana mainnet shape, about 9,300 updates a second. The 1,000 client row is a local validator cluster at about 800 updates a second, on an earlier build.
- RDMA is measured through the loopback of one NIC, with no second machine.

</details>

## Features

- Publishing is one write into shared memory. It never blocks.
- One lane per publishing thread. Events from all lanes are put in order.
- The journal keeps recent events in a fixed amount of memory, so a reader can replay.
- Network readers are served by one thread per core, in the wire format you write.
- Same-machine readers map the journal read-only: no socket, no serialisation.
- A reader that missed events is told exactly where.

## Usage

Describe the event and publish it:

```rust
#[derive(Clone, Copy, PartialEq, SchemaRead, SchemaWrite)]
#[wincode(crate = "hydrant::wincode")]
struct Message {
    id: u64,
}

impl Event for Message {
    const STREAM: &str = "ring.messages";
    const MAX_PAYLOAD: usize = 1024;

    fn position(&self) -> u64 {
        self.id
    }
}

let mut publisher = Publisher::<Message>::create(Path::new("/tmp/events"))?;
publisher.publish(&Message { id: 7 }, b"hello")?;
```

Receive it in another process on the same machine:

```rust
let mut receiver = Receiver::<Message>::open(Path::new("/tmp/events"))?;
loop {
    match receiver.next() {
        Received::Event { header, payload } => println!("{} {}", header.id, payload.escape_ascii()),
        Received::Gap { cause, resume } => eprintln!("missed {cause:?}, resume at {resume}"),
        Received::Lapped { resume } => eprintln!("lapped, resume at {resume}"),
        Received::Idle => receiver.park(),
        Received::Ended => break,
    }
}
```

The same stream reaches other machines through two more crates, with no protocol code:

| Reader | Serve | Receive |
|---|---|---|
| Any machine, gRPC ([`grpc-hydrant`](grpc-hydrant)) | `Server::<Message>::serve(events, addr)` | `Client::<Message>::connect(url).await?.subscribe(None)` |
| Another machine, RDMA ([`rdma-hydrant`](rdma-hydrant)) | `Pumped::shared::<Message>(events, share)` then `Exporter::<Message>::bind(share, addr)?.serve(pace)` | `Subscriber::over(Remote::<Message>::connect(addr)?)` |

Each has a runnable example (Linux, Rust 1.98.1 or later): [`examples/ring`](examples/ring), [`examples/grpc`](examples/grpc) and [`examples/rdma`](examples/rdma).

```
cargo run --release --example ring -- publish /tmp/events
cargo run --release --example ring -- receive /tmp/events
```

## Built on hydrant: solana-hydrant

[`solana-hydrant`](solana-hydrant) is a full daemon built on hydrant. It serves a Solana validator's account updates over Yellowstone-compatible gRPC, to same-machine readers and, with [`rdma-hydrant`](rdma-hydrant), to readers on other machines, in place of the geyser plugin.

The comparison with the plugin is at the top of this page. See [`solana-hydrant/README.md`](solana-hydrant/README.md) for how it was measured and how to run it.

## License

Apache-2.0
