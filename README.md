# hydrant

hydrant is a Rust library for streaming events from one process to many readers through shared memory.

A publisher writes each event once into a ring and never waits for a reader. A second process reads the ring into an in-memory journal and serves it to readers, over the network or to other processes on the same machine.

```
publisher threads -> ring (shared memory) -> pump -> journal -> readers
```

## Against the Solana geyser plugin

[`solana-hydrant`](solana-hydrant) serves a validator's account updates in place of the geyser plugin:

| Use | When your reader is | Readers | hydrant, median | geyser plugin, median | |
|---|---|---|---|---|---|
| **shared ring** | on the validator's machine | 1 | 8 µs | 17 µs | **2x faster** |
| **RDMA** | on another machine with an RDMA NIC (measured through one NIC's loopback) | 1 | 12 µs | 17 µs | **1.4x faster** |
| **gRPC** | anywhere, in any number | 16 | 28 µs | 42 µs | **1.5x faster** |
| | | 1 | 19 µs | 17 µs | plugin 2 µs ahead |

The validator spends **3.8x less time per update** with one client, 216 ns against 826 ns, and 2.4x less with 16.

On a lighter load (about 800 updates a second, an earlier build), up to 1,000 clients, p50 / p99:

| Clients | geyser plugin | hydrant gRPC | hydrant RDMA (estimated) |
|---|---|---|---|
| 16 | 37 µs / 190 µs | **21 µs / 83 µs** | 5 µs / 18 µs |
| 256 | 1.8 ms / 32 ms | **0.3 ms / 1.4 ms** | 25 µs / 57 µs |
| 1,000 | 7.4 ms / 184 ms | **1.9 ms / 21 ms** | 0.09 ms / 0.18 ms |

gRPC is measured at every row, and it serves 1,000 clients with 0.7 cores outside the validator, against 2.2 cores inside it for the plugin. RDMA is measured with one reader, where it is faster than gRPC: 12 µs against 19 µs. Its other rows are estimates for small updates and readers on separate machines, from the measured cost of one thread writing to that many readers through the NIC (0.16 µs per reader); the exporter that serves many readers that way is being built.

All figures are measured on one machine. Every figure and how it was measured: [measurements](solana-hydrant/docs/benchmarks.md).

## Features

- Publishing copies the event into shared memory and returns. It never waits for a reader.
- Readers on the same machine map the journal: no socket, no serialisation.
- Readers on other machines use gRPC ([`grpc-hydrant`](grpc-hydrant)) or RDMA ([`rdma-hydrant`](rdma-hydrant)).
- A reader can replay recent events, and one that missed events is told exactly where.

## Usage

Three runnable examples (Linux, Rust 1.98.1 or later):

- [`examples/ring`](examples/ring): publish events and receive them on the same machine.
- [`examples/grpc`](examples/grpc): serve them to gRPC clients.
- [`examples/rdma`](examples/rdma): serve them to a reader on another machine.

```
cargo run --release --example ring -- publish /tmp/events
cargo run --release --example ring -- receive /tmp/events
```

## License

Apache-2.0
