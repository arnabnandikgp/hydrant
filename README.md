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

From publish to the client holding the update, p50 / p99, the median of 3 runs (5 for the light load at 2 clients). Every client gets every update. The shared ring column is a reader that spins on its own core. A gRPC figure is that of the first client to connect.

Mainnet-sized load: synthetic, 8,300 updates a second, evenly spaced, with the sizes of a mainnet capture: 7.6 KB on average, about 41 a second of 1 MiB.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 8.2 µs / 260 µs | 8.6 µs / 148 µs | **2.2 µs / 170 µs** | 4.3 µs / 565 µs |
| 16 | 18 µs / 9.0 ms | 20 µs / 2.8 ms | **2.4 µs / 192 µs** | 6.4 µs / 8.9 ms |

Light load: a 60 s recording of a local 3-node cluster driven by `bench-tps`, replayed at its recorded times: 812 updates a second, 1.1 KB on average, in bursts of about 41.

| Clients | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 2 | 11 µs / 54 µs | 8.7 µs / 97 µs | **1.6 µs / 26 µs** | 4.2 µs / 74 µs |
| 16 | 57 µs / 223 µs | 61 µs / 148 µs | **1.7 µs / 22 µs** | 7.2 µs / 352 µs |
| 256 | 1.5 ms / 12.8 ms | 1.3 ms / 6.5 ms | **1.7 µs / 23 µs** | 524 µs / 6.2 ms |
| 1,000 | 7.3 ms / 93 ms | 5.9 ms / 48 ms | **1.7 µs / 40 µs** | 2.3 ms / 38 ms |

### Against the plugin

| | Median latency | |
|---|---|---|
| shared ring | 3.7x faster at 2 clients and 7.5x at 16 on the mainnet-sized load, 6.6x and 34x on the light load | for the readers on the validator's machine |
| gRPC | level at 2 clients on the mainnet-sized load, 1.1x slower at 16; on the light load 1.2x faster at 2 clients, 1.1x slower at 16, 1.2x faster at 256 and 1,000 | |
| RDMA | 1.9x faster at 2 clients and 2.8x at 16 on the mainnet-sized load, 2.5x to 8.0x on the light load | one thread serves every reader |

With 16 clients on the mainnet-sized load, gRPC's p99 is 3.2x lower than the plugin's and RDMA's is level with it.

Publishing costs the validator 326 ns per update with one gRPC client and 312 ns with one shared-ring reader, on a local cluster at about 840 updates a second. The plugin costs it 348 ns with one client and 283 ns with 16. hydrant serves clients outside the validator; the plugin serves them inside it.

### How it was measured

- One machine, an AMD Ryzen 9 9950X (16 cores, 32 threads), Linux 6.8.0-147-generic, hydrant at commit 696359f, 2026-12-12. Every process of a cell is pinned to one half of the machine, cores 0 to 7 and their siblings, and a run that saw other load there was run again. The 2-client cells, measured again at the later commits a5850cc and 42a0f27, agree at p50 within 0.9 µs, and their tails differ about as much as two runs of one commit.
- A run lasts 100 s on the mainnet-sized load and 60 s on the light load, and starts with an empty journal.
- RDMA ran through one NIC's loopback, so every reader's bytes cross that NIC. gRPC on the same machine never touches a NIC.
- The mainnet-sized load stops at 16 clients. At 256 it is 16 GB/s of deliveries.
- The shared ring column is a spinning reader, which holds a core. A sleeping reader holds none and reads 3.3 µs / 178 µs at 2 clients on the mainnet-sized load, and 5.0 µs / 418 µs among 1,000 on the light load.
- The daemon starts each update one gRPC client later than the last, so the first client to connect is not favoured: among 1,000 clients the clients' own medians run from 5.7 to 6.2 ms, and the plugin's from 6.5 to 8.7 ms.
- Where runs differ, the tables give the median. The light load's p99 at 2 clients ranged from 79 to 186 µs for gRPC, 13 to 37 µs for the shared ring and 62 to 110 µs for RDMA between runs. Its p99.9, the 49th slowest of 48,561 updates, ranged from 0.7 to 3.0 ms for gRPC and from 98 µs to 3.6 ms for a sleeping shared-ring reader.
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

Off Linux hydrant builds and the examples run, but there is no ring: `hydrant::ring::SUPPORTED` is false, publishing succeeds and discards every event, and nothing reaches a reader. The examples print a warning.

`publish` creates the stream and refuses a directory that already holds one, so remove `/tmp/events` before publishing again. On Linux the `rdma` example, and `cargo build --examples` or `cargo test`, which build it, link `libibverbs.so.1` (package `libibverbs1` on Debian and Ubuntu).

hydrant builds against patched crates, pinned under `[patch.crates-io]` in `Cargo.toml` and listed in [UPSTREAM.md](UPSTREAM.md). Cargo reads that section only from the root of the workspace being built. To depend on hydrant by git, copy it into your own root `Cargo.toml` until the patches are released upstream.

## License

Apache-2.0
