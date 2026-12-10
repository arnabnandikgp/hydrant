# hydrant

hydrant is a Rust library for streaming events from one process to many readers through shared memory.

A publisher writes each event once into a ring and never waits for a reader. A second process reads the ring into an in-memory journal and serves it to readers, over the network or to other processes on the same machine.

```
publisher threads -> ring (shared memory) -> pump -> journal -> readers
```

## Against the Solana geyser plugin

[`solana-hydrant`](solana-hydrant) serves a validator's account updates in place of the geyser plugin:

| Your reader is | Use | Median latency | Against the geyser plugin |
|---|---|---|---|
| on the validator's machine | **shared ring** | 8 µs | **2x faster** |
| on another machine | **RDMA** | 12 µs | **1.4x faster** |
| many clients, anywhere | **gRPC** | 28 µs at 16 clients | **1.5x faster** |

The validator spends **3.8x less time per update**: 216 ns against 826 ns.

As clients are added, hydrant pulls further ahead of the plugin:

| Clients | geyser plugin, p50 / p99 | hydrant gRPC, p50 / p99 | hydrant RDMA, p50 / p99 |
|---|---|---|---|
| 16 | 37 µs / 190 µs | **21 µs / 83 µs** | **7 µs / 25 µs** (estimated) |
| 256 | 1.8 ms / 32 ms | **0.3 ms / 1.4 ms** | **0.1 ms / 0.4 ms** (estimated) |
| 1,000 | 7.4 ms / 184 ms | **1.9 ms / 21 ms** | **0.6 ms / 6.4 ms** (estimated) |

Serving 1,000 clients takes 0.7 cores outside the validator, against 2.2 cores inside it for the plugin. The RDMA figures are estimates for readers on separate machines; RDMA has been measured with one reader.

Every figure, and the one case where the plugin is ahead: [measurements](solana-hydrant/docs/benchmarks.md).

## Features

- Publishing is one write into shared memory. It never blocks.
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
