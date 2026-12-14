# hydrant

hydrant is a Rust library for streaming events from one process to many readers through shared memory.

![hydrant architecture: publisher threads write into a shared-memory ring, the daemon pumps it into a journal, and readers follow the journal through shared memory, gRPC or RDMA](docs/architecture.svg)

## Crates

| Crate | What it does |
|---|---|
| [`hydrant`](hydrant) | The core: the shared-memory ring, the pump, the journal and its readers. |
| [`hydrant-grpc`](hydrant-grpc) | Serves a journal to gRPC clients. |
| [`hydrant-rdma`](hydrant-rdma) | Follows a journal on another machine through one-sided RDMA writes. |
| [`hydrant-solana`](hydrant-solana) | A daemon that serves a validator's account updates over gRPC, a shared journal and RDMA. |

## Against the Solana geyser plugin

[`hydrant-solana`](hydrant-solana) replaces the geyser plugin. A client reads the validator's account updates in one of three ways:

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

![p50 and p99 latency on the mainnet-sized load for 2 and 16 clients: the shared ring has the lowest median (2.2 and 2.4 µs), against 8.2 and 18 µs for the geyser plugin](docs/latency-mainnet.svg)

Light load: a 60 s recording of a local 3-node cluster driven by `bench-tps`, replayed at its recorded times: 812 updates a second, 1.1 KB on average, in bursts of about 41.

![p50 and p99 latency on the light load for 2 to 1,000 clients: the shared ring stays at 1.6 to 1.7 µs median while the geyser plugin rises from 11 µs to 7.3 ms](docs/latency-light.svg)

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
- All figures: [measurements](hydrant-solana/docs/benchmarks.md).

## Features

- Publishing copies the event into shared memory and returns. It never waits for a reader.
- Readers on the same machine map the journal: no socket, no serialisation.
- Readers on other machines use gRPC ([`hydrant-grpc`](hydrant-grpc)) or RDMA ([`hydrant-rdma`](hydrant-rdma)).
- A reader can replay recent events, and one that missed events is told exactly where.

## Usage

### With a Solana validator

Three parts. The validator and the daemon run on the same machine; clients run anywhere.

1. **The validator** writes every account update into shared memory. Build `agave-validator` from [`loocapro/hydrant-account-publisher`](https://github.com/loocapro/agave/tree/loocapro/hydrant-account-publisher) and start it with the stream on. The stream lives in `<ledger>/events`.

   ```
   AGAVE_EVENTS=accounts.update agave-validator --ledger <ledger> --account-update-stream …
   ```

2. **The daemon**, `hydrant-solana`, reads the stream, keeps a journal and serves clients. Run it as the validator's user:

   ```
   cargo build --release -p hydrant-solana
   ./target/release/hydrant-solana --ledger <ledger> \
       --grpc 0.0.0.0:10000 --shared-ring /run/hydrant --rdma 10.0.0.5:9300
   ```

   - `--ledger` is the validator's ledger, `ledger` by default as for `agave-validator`: the daemon reads the stream in `<ledger>/events` and exits with status 2 at start when the ledger is not there. `--events-dir <dir>` names the stream's directory instead.
   - `--grpc` serves gRPC.
   - `--shared-ring` shares the journal with readers on the same machine.
   - `--rdma` serves readers on other machines. It needs `--shared-ring`, Linux and `libibverbs.so.1` (`libibverbs1` on Debian and Ubuntu).

   Leave out `--grpc`, `--shared-ring` or `--rdma` to leave out that way. The daemon restarts without restarting the validator. Flags, TLS, journal sizing, metrics and restarts without losing updates: [running.md](hydrant-solana/docs/running.md).

3. **Clients** pick a way to read:

   | Way | Client runs | p50, 2 clients | Connect with |
   |---|---|---|---|
   | gRPC, `--grpc` | anywhere | 8.6 µs | any Yellowstone client, at `http://<host>:10000` |
   | shared ring, `--shared-ring` | on the validator's machine | 2.2 µs | `Receiver::attach_when_serving("/run/hydrant".as_ref())` |
   | RDMA, `--rdma` | another machine with an RDMA NIC | 4.3 µs | `Receiver::over(Remote::connect("10.0.0.5:9300")?)` |

   Complete clients: [grpc](hydrant-solana/examples/grpc.rs), [ring](hydrant-solana/examples/ring.rs), [rdma](hydrant-solana/examples/rdma.rs). Every update carries the time it was published, so a client can measure its own latency.

### Without a validator

On Linux, `publish` stands in for the validator:

```
cargo run --release -p hydrant-solana --example publish -- /tmp/events
cargo run --release -p hydrant-solana -- --events-dir /tmp/events --shared-ring /tmp/share
cargo run --release -p hydrant-solana --example ring -- /tmp/share
```

On any platform, the daemon can serve a bundled capture: see the [hydrant-solana quick start](hydrant-solana/README.md#quick-start).

### As a library

hydrant is not tied to Solana. [`hydrant`](hydrant) publishes your own events and reads them on the same machine; [`hydrant-grpc`](hydrant-grpc) and [`hydrant-rdma`](hydrant-rdma) serve them to other machines. Each has runnable examples:

```
cargo run --release -p hydrant --example ring -- publish /tmp/events
cargo run --release -p hydrant --example ring -- receive /tmp/events
```

Notes:

- Run `publish` once per directory: it refuses a directory that already holds a stream. Delete `/tmp/events` to start over.
- Off Linux, hydrant builds and the examples run, but there is no ring (`hydrant::ring::SUPPORTED` is false). Publishing discards every event, so readers get nothing. The examples warn about this.
- On Linux, the `rdma` examples need `libibverbs.so.1` to export or read, and open it only then: building them, `cargo test` and the rest of a binary that holds `hydrant-rdma` need no RDMA library.
- hydrant uses patched crates, pinned under `[patch.crates-io]` in `Cargo.toml` and listed in [UPSTREAM.md](UPSTREAM.md). Cargo only reads that section from the root `Cargo.toml` of the workspace being built, so if you depend on hydrant by git, copy it into yours until the patches land upstream.

## License

Apache-2.0
