# hydrant

hydrant is a Rust library for streaming events from one process to many readers through shared memory.

> hydrant is not on crates.io yet: it needs unreleased changes to shaq ([#251](https://github.com/anza-xyz/shaq/pull/251), [#256](https://github.com/anza-xyz/shaq/issues/256)) and agave-sdk ([#299](https://github.com/anza-xyz/agave-sdk/pull/299), [#300](https://github.com/anza-xyz/agave-sdk/pull/300)).
> Until they land, depend on it by git and copy its `[patch.crates-io]` section, see [UPSTREAM.md](UPSTREAM.md).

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

![Median latency, publish to client, on a replayed cluster load at 812 updates a second: the shared ring stays at 0.7 to 0.8 µs from 2 to 1,000 clients, while the geyser plugin rises from 9.9 µs to 7.1 ms](docs/latency.svg)

A 60 s cluster recording replayed at 812 updates a second; every client receives every update. Full results, p99 and a mainnet-sized load: [benchmarks](docs/benchmarks.md).

### Against the plugin

| | Median latency | |
|---|---|---|
| shared ring | 4.5x faster at 2 clients and 8.7x at 16 on the mainnet-sized load, 14x and 62x on the light load | for the readers on the validator's machine |
| gRPC | level at 2 clients on the mainnet-sized load, 1.1x slower at 16; on the light load 1.2x faster at 2 clients, 1.3x slower at 16, 1.3x faster at 256 and 1.3x faster at 1,000 | |
| RDMA | 2.2x faster at 2 clients and 3.0x at 16 on the mainnet-sized load, 2.7x to 6.9x on the light load | one thread serves every reader |

At 16 clients on the mainnet-sized load, gRPC's p99 is 3.4x lower than the plugin's. RDMA's p99 is 1.1x lower than the plugin's.

What publishing costs the validator per update, on a local cluster at about 840 updates a second:

- hydrant: 340 ns with one gRPC client, 335 ns with one shared-ring reader.
- plugin: 346 ns with one client, 277 ns with 16.

hydrant serves its clients outside the validator. The plugin serves them inside it.

### How it was measured

- One machine: AMD Ryzen 9 9950X (16 cores), Linux 6.8, hydrant 6289f25, 2026-12-23. Every process of the mainnet-sized load runs on cores 8 to 15 and their siblings, and of the light load on cores 0 to 7 and theirs, in the same layout. Runs disturbed by other load were redone.
- Each run lasts 100 s (mainnet-sized) or 60 s (light) and starts from an empty journal. The tables show the median run.
- RDMA goes through one NIC in loopback. gRPC never touches a NIC.
- gRPC was measured with h2 writing up to 32 DATA frames at once ([hyperium/h2 #903](https://github.com/hyperium/h2/pull/903)); stock h2 makes one write per frame.
- The mainnet-sized load stops at 16 clients: 256 would be 16 GB/s.
- The shared ring column is a spinning reader, which uses a whole core. A sleeping reader uses none and reads 3.3 µs / 201 µs (mainnet-sized, 2 clients) and 3.2 µs / 410 µs (light, 1,000 clients).
- The daemon's pump sleeps once its ring has been empty for 12 µs, so on the evenly spaced mainnet-sized load nearly every update wakes it. With `--pump-spin-us` above the gap between updates the pump stays awake on one core, and the shared ring reads 0.6 µs / 172 µs at 2 clients and 0.7 µs / 192 µs at 16.
- gRPC rotates which client gets each update first, so no client is favoured. At 1,000 clients each client's median is 5.2 to 5.4 ms, against 6.2 to 8.3 ms with the plugin.
- Tails vary between runs. Light load, 2 clients, p99: gRPC 64 to 75 µs, shared ring 18 to 48 µs, RDMA 47 to 106 µs.
- Against the previous measurement, at c4582e2 on 2026-12-18: the shared ring's p50 at 2 clients went from 2.3 µs to 2.0 µs on the mainnet-sized load and from 1.6 µs to 0.7 µs on the light load; the plugin's went from 8.4 µs to 9.0 µs and from 9.9 µs to 9.9 µs.
- All figures: [measurements](hydrant-solana/docs/benchmarks.md).

## Against other libraries

One producer sends 1,100-byte updates at 8,300 a second, mainnet's rate, to readers that poll. Each library runs in its fastest mode. hydrant is shown twice: readers as threads inside its process, and readers in other processes.

![Median latency with 8 readers: disruptor 151 ns; hydrant with reader threads 161 ns and with reader processes 201 ns; crossbeam 402 ns, bus 442 ns, iceoryx2 588 ns, Unix sockets 1.7 µs, tokio broadcast 2.6 µs](docs/libraries-latency.svg)

![From 1 to 14 readers, hydrant's latency goes from 90 to 181 ns and its producer cost stays at 35 to 38 ns, while crossbeam's producer cost rises from 142 to 922 ns](docs/libraries-scaling.svg)

- hydrant's writer pays 35 to 38 ns an update for 1 to 14 readers. crossbeam pays one send per reader: 142 ns for one, 922 ns for 14.
- disruptor's producer pays less, 26 to 27 ns, and its readers have the update 10 ns sooner at 8 and 14 readers, but its readers cannot sleep, a stalled reader stops its producer, and it cannot reach another process.
- With 128 KiB updates, crossbeam, tokio, bus and iceoryx2 deliver in 4.2 to 4.3 µs, hydrant in 7.3 µs.
- Every mode, size and rate, with CPU, memory and a stalled reader: [the full study](docs/study/hydrant-vs-crossbeam.html).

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
   | gRPC, `--grpc` | anywhere | 9.0 µs | any Yellowstone client, at `http://<host>:10000` |
   | shared ring, `--shared-ring` | on the validator's machine | 2.0 µs | `Receiver::attach_when_serving("/run/hydrant".as_ref())` |
   | RDMA, `--rdma` | another machine with an RDMA NIC | 4.1 µs | `Receiver::over(Remote::connect("10.0.0.5:9300")?)` |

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
