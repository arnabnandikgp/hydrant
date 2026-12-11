# hydrant

hydrant is a Rust library for streaming events from one process to many readers through shared memory.

![hydrant architecture: publisher threads write into a shared-memory ring, the daemon pumps it into a journal, and readers follow the journal through shared memory, gRPC or RDMA](docs/architecture.svg)

## Against the Solana geyser plugin

[`solana-hydrant`](solana-hydrant) replaces the geyser plugin. A client reads the validator's account updates in one of three ways:

| Way | Where the client runs |
|---|---|
| shared ring | on the validator's machine |
| RDMA | on another machine with an RDMA NIC |
| gRPC | anywhere |

### Latency

From publish to the client holding the update, p50 / p99. Every client gets every update.

Mainnet-shaped load: 9,300 updates a second, 6 KB on average.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 18 µs / 372 µs | 19 µs / 184 µs | **7 µs / 106 µs** | 12 µs / 263 µs (1 reader) |
| 16 | 39 µs / 5.2 ms | 26 µs / 1.8 ms | **7 µs / 125 µs** | 30 µs / 4.2 ms |

Light load: 940 updates a second, 2.2 KB on average.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 23 µs / 44 µs | 23 µs / 46 µs | **11 µs / 20 µs** | 17 µs / 35 µs |
| 16 | 41 µs / 70 µs | 32 µs / 52 µs | **11 µs / 20 µs** | 31 µs / 83 µs |
| 256 | 268 µs / 730 µs | 184 µs / 485 µs | | 227 µs / 957 µs |
| 1,000 | 1.3 ms / 5.9 ms | 0.7 ms / 4.5 ms | | 0.8 ms / 3.8 ms |

### Against the plugin

| | Median latency | |
|---|---|---|
| shared ring | 2.6x faster | for the few readers on the validator's machine |
| gRPC | level at 2 clients, 1.3x to 1.5x faster at 16, 1.9x at 1,000 | |
| RDMA | 1.5x faster with one reader, 1.3x at 16, 1.6x at 1,000 | one thread serves every reader |

Publishing costs the validator 216 ns per update, against 826 ns for the plugin. hydrant serves clients outside the validator; the plugin serves them inside it.

### How it was measured

- One machine, one run of 330 s per cell.
- RDMA ran through one NIC's loopback, so every reader's bytes cross that NIC. gRPC on the same machine never touches a NIC. That is why gRPC is ahead of RDMA at 256 readers here.
- The mainnet-shaped load stops at 16 clients. At 256 it is 14 GB/s, more than the machine moves.
- The shared ring stops at 16 readers. Each reader holds a core on the validator's machine.
- Every figure: [measurements](solana-hydrant/docs/benchmarks.md).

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

hydrant builds against patched crates, pinned under `[patch.crates-io]` in `Cargo.toml` and listed in [UPSTREAM.md](UPSTREAM.md). Cargo reads that section only from the root of the workspace being built. To depend on hydrant by git, copy it into your own root `Cargo.toml` until the patches are released upstream.

## License

Apache-2.0
