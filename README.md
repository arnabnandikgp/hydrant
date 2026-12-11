# hydrant

hydrant is a Rust library for streaming events from one process to many readers through shared memory.

A publisher writes each event once into a ring and never waits for a reader. A second process reads the ring into an in-memory journal and serves it to readers, over the network or to other processes on the same machine.

```
publisher threads -> ring (shared memory) -> pump -> journal -> readers
```

## Against the Solana geyser plugin

[`solana-hydrant`](solana-hydrant) serves a validator's account updates in place of the geyser plugin, in three ways:

- **shared ring**: the reader is on the validator's machine.
- **RDMA**: the reader is on another machine with an RDMA NIC.
- **gRPC**: the reader is anywhere.

Time from the validator publishing an update to the client holding it, p50 / p99. Every client receives every update.

Mainnet-shaped load (9,300 updates a second, 6 KB on average, some near 1 MB):

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|
| 2 | 18 µs / 372 µs | 19 µs / 184 µs | **7 µs / 106 µs** | 9 µs / 124 µs | 12 µs / 263 µs (1 reader) |
| 16 | 39 µs / 5.2 ms | 26 µs / 1.8 ms | **7 µs / 125 µs** | 10 µs / 162 µs | 30 µs / 4.2 ms |

Light load (940 updates a second, 2.2 KB on average):

| Clients | geyser plugin | hydrant gRPC | shared ring, spinning reader | shared ring, sleeping reader | hydrant RDMA |
|---|---|---|---|---|---|
| 2 | 23 µs / 44 µs | 23 µs / 46 µs | **11 µs / 20 µs** | 16 µs / 30 µs | 17 µs / 35 µs |
| 16 | 41 µs / 70 µs | 32 µs / 52 µs | **11 µs / 20 µs** | 17 µs / 32 µs | 31 µs / 83 µs |
| 256 | 268 µs / 730 µs | 184 µs / 485 µs | **11 µs / 20 µs** | 19 to 66 µs / 86 to 137 µs | 227 µs / 957 µs |
| 1,000 | 1.3 ms / 5.9 ms | 0.7 ms / 4.5 ms | **11 µs / 21 µs** | 237 µs / 325 µs | 0.8 ms / 3.8 ms |

- **Shared ring**: 2.6x faster than the plugin at the median with 2 clients. A spinning reader holds one core and does not slow down with more readers: 11 µs beside 998 sleeping ones. A sleeping reader holds no core and is woken for each burst: 16 µs among 2 and 237 µs among 1,000, where the plugin takes 1.3 ms.
- **gRPC**: level with the plugin at 2 clients, with half the p99 on the mainnet-shaped load. 1.3x to 1.5x faster at 16, 1.5x at 256 and 1.9x at 1,000.
- **RDMA**: 1.5x faster than the plugin with one reader and 1.3x at 2 and 16. With 1,000 readers one exporter thread serves them all in 1.6x less time than the plugin. Both ends were on one machine, through one NIC's loopback, so every reader's bytes cross that one NIC, which gRPC on the same machine never touches: that is why gRPC is ahead of RDMA here at 256 readers and at the median at 1,000.
- **Load on the validator**: publishing costs the validator 216 ns per update against 826 ns for the plugin. Serving 1,000 clients takes 2.9 cores outside the validator for gRPC, 1 core for the RDMA exporter and 0.14 cores for the shared ring, against 4.9 cores inside the validator for the plugin.

All figures are from one machine, one run of 330 s per cell. A mainnet-rate stream to 256 or more clients (14 GB/s and up) is more than that machine moves, so the mainnet-shaped load stops at 16. Every figure and how it was measured: [measurements](solana-hydrant/docs/benchmarks.md).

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
