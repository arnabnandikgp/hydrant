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

Time from publish until the client has the update, as p50 / p99.

- Median of 3 runs (5 for the light load at 2 clients).
- Every client receives every update.
- The shared ring reader spins on its own core.
- gRPC figures are for the first client that connected.

Mainnet-sized load: synthetic, 8,300 updates a second, evenly spaced. Sizes come from a mainnet capture: 7.6 KB on average, with about 41 updates a second of 1 MiB.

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

At 16 clients on the mainnet-sized load, gRPC's p99 is 3.2x lower than the plugin's. RDMA's p99 matches the plugin's.

What publishing costs the validator per update, on a local cluster at about 840 updates a second:

- hydrant: 326 ns with one gRPC client, 312 ns with one shared-ring reader.
- plugin: 348 ns with one client, 283 ns with 16.

hydrant serves its clients outside the validator. The plugin serves them inside it.

### How it was measured

- One machine: AMD Ryzen 9 9950X (16 cores), Linux 6.8, hydrant 696359f, 2026-12-12. Every process runs on cores 0 to 7 and their siblings. Runs disturbed by other load were redone.
- Each run lasts 100 s (mainnet-sized) or 60 s (light) and starts from an empty journal. The tables show the median run.
- RDMA goes through one NIC in loopback. gRPC never touches a NIC.
- The mainnet-sized load stops at 16 clients: 256 would be 16 GB/s.
- The shared ring column is a spinning reader, which uses a whole core. A sleeping reader uses none and reads 3.3 µs / 178 µs (mainnet-sized, 2 clients) and 5.0 µs / 418 µs (light, 1,000 clients).
- gRPC rotates which client gets each update first, so no client is favoured. At 1,000 clients each client's median is 5.7 to 6.2 ms, against 6.5 to 8.7 ms with the plugin.
- Tails vary between runs. Light load, 2 clients, p99: gRPC 79 to 186 µs, shared ring 13 to 37 µs, RDMA 62 to 110 µs.
- Checked again at a5850cc and 42a0f27: p50 within 0.9 µs.
- All figures: [measurements](solana-hydrant/docs/benchmarks.md).

## Features

- Publishing copies the event into shared memory and returns. It never waits for a reader.
- Readers on the same machine map the journal: no socket, no serialisation.
- Readers on other machines use gRPC ([`hydrant-grpc`](hydrant-grpc)) or RDMA ([`hydrant-rdma`](hydrant-rdma)).
- A reader can replay recent events, and one that missed events is told exactly where.

## How the shared ring works

![hydrant's shared ring: publisher threads write cells into a shaq ring, the daemon appends each update once to a sealed memfd journal, and readers on the same machine map it read-only](hydrant/docs/ring.svg)

Publisher threads write cells into a shared-memory ring. The daemon reads them and appends each update once to a sealed memfd journal. Readers on the same machine find it through links in the share dir and map it read-only: no socket, no serialisation. An idle reader either spins on its own core or parks on a futex that the daemon wakes through the bell.

Diagrams, one mechanism each:

- [Lanes to journal](hydrant/docs/lanes-to-journal.svg): cells assembled per lane, ordered by publish time, every loss a gap.
- [Journal layout](hydrant/docs/journal-layout.svg): the memfd's control region, segments and large area.
- [Attach](hydrant/docs/attach.svg): the checks a reader makes before it trusts the share dir.
- [Follower read](hydrant/docs/follower-read.svg): copy, re-check, then trust.
- [Park and wake](hydrant/docs/park-and-wake.svg): why a parked reader never misses a wake-up.
- [Ring reader restart](hydrant/docs/ring-reader-restart.svg): when a restarted daemon takes the ring's slot back.

## Usage

Three runnable examples (Linux, Rust 1.98.1 or later):

- [`hydrant/examples/ring`](hydrant/examples/ring): publish events and receive them on the same machine.
- [`hydrant/examples/grpc`](hydrant/examples/grpc): serve them to gRPC clients.
- [`hydrant/examples/rdma`](hydrant/examples/rdma): serve them to a reader on another machine.

```
cargo run --release -p hydrant --example ring -- publish /tmp/events
cargo run --release -p hydrant --example ring -- receive /tmp/events
```

Notes:

- Run `publish` once per directory: it refuses a directory that already holds a stream. Delete `/tmp/events` to start over.
- Off Linux, hydrant builds and the examples run, but there is no ring (`hydrant::ring::SUPPORTED` is false). Publishing discards every event, so readers get nothing. The examples warn about this.
- On Linux, the `rdma` example needs `libibverbs.so.1` (`libibverbs1` on Debian and Ubuntu). `cargo build --examples` and `cargo test` build it too.
- hydrant uses patched crates, pinned under `[patch.crates-io]` in `Cargo.toml` and listed in [UPSTREAM.md](UPSTREAM.md). Cargo only reads that section from the root `Cargo.toml` of the workspace being built, so if you depend on hydrant by git, copy it into yours until the patches land upstream.

## License

Apache-2.0
