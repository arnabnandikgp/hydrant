# hydrant-solana

![hydrant-solana: the validator publishes account updates into a shaq ring; the daemon reassembles them, appends each once to a journal, and serves gRPC, the share dir and RDMA](docs/overview.svg)

The validator publishes each account update into a shared-memory ring; a large account spans several cells. The daemon reassembles each update and appends it once to a journal, which serves gRPC clients (`--listen`), programs on the same machine through the share dir (`--share-dir`), and readers on other machines through its RDMA exporter (`--rdma-listen`).

A daemon built on [hydrant](../README.md) that serves a Solana validator's account updates from outside the validator, in place of the Yellowstone geyser plugin.

The validator writes each update once into a shared-memory ring. The daemon reads the ring and serves the updates over gRPC to clients anywhere and through a shared ring to programs on the validator's machine. An [`hydrant-rdma`](../hydrant-rdma) exporter next to the daemon serves readers on other machines.

## Against the geyser plugin

A client reads the validator's account updates in one of three ways:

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
- All figures: [measurements](docs/benchmarks.md).

## Features

- Yellowstone gRPC account subscriptions, for existing clients. `subscribe_with_reconnect` and slot, transaction or block filters are not served.
- Replay from a slot with `from_slot`.
- A slow or crashed client costs the validator nothing.
- The daemon restarts without restarting the validator.
- Programs on the validator's machine can read updates straight from shared memory.

It serves account updates at processed commitment. It does not serve slots, transactions or blocks.

## Quick start

Build from the repository root (Rust 1.98.1 or later):

```
cargo build --release -p hydrant-solana --bins --examples
```

On Linux the `rdma` example links `libibverbs.so.1` (package `libibverbs1` on Debian and Ubuntu). The daemon links it only when built with `--features rdma`, and the other examples never do.

Serve the bundled capture and read it. This works on any platform. Start a client once the daemon prints `listening on 127.0.0.1:10000`. The first `cargo run` of the daemon builds it again for some seconds, and a client started before that line is refused the connection.

```
cargo run --release -p hydrant-solana -- --capture hydrant-solana/tests/fixtures/capture-small.bin --pace max --wait-for 1
cargo run --release -p hydrant-solana --example grpc
```

Serve live updates on Linux. `publish` stands in for a validator. It creates the stream and refuses a directory that already holds one, so remove `/tmp/events` before publishing again:

```
cargo run --release -p hydrant-solana --example publish -- /tmp/events
cargo run --release -p hydrant-solana -- --events-dir /tmp/events --listen 127.0.0.1:10000 --share-dir /tmp/share
cargo run --release -p hydrant-solana --example grpc               # gRPC client
cargo run --release -p hydrant-solana --example ring -- /tmp/share # same-machine reader
```

## With a validator

Build `agave-validator` from the branch [`loocapro/hydrant-account-publisher`](https://github.com/loocapro/agave/tree/loocapro/hydrant-account-publisher) and start it with the stream on. It creates the ring in `<ledger>/events`.

```
AGAVE_EVENTS=accounts.update agave-validator --ledger <ledger> --account-update-stream …
./hydrant-solana --events-dir <ledger>/events --listen 127.0.0.1:10000
```

## Reading over gRPC

Use any Yellowstone client. Updates can be larger than tonic's 4 MiB default, so raise the limit:

```rust
let client = GeyserClient::connect("http://127.0.0.1:10000").await?;
let mut client = client.max_decoding_message_size(64 << 20);
let request = SubscribeRequest {
    accounts: [("all".to_owned(), SubscribeRequestFilterAccounts::default())].into(),
    ..Default::default()
};
let mut updates = client.subscribe(once(request)).await?.into_inner();
while let Some(update) = updates.message().await? {
    if let Some(UpdateOneof::Account(account)) = update.update_oneof
        && let Some(info) = account.account
    {
        let pubkey = Pubkey::try_from(info.pubkey.as_slice())?;
        println!("{pubkey} {} {}", account.slot, info.data.len());
    }
}
```

[`examples/grpc.rs`](examples/grpc.rs) is the complete program. It also takes a slot to replay from.

Filters, statuses and differences from the plugin: [docs/grpc.md](docs/grpc.md).

## Reading from the same machine

Start the daemon with `--share-dir` and attach to that directory:

```rust
use hydrant_solana::{Received, Receiver};

let mut receiver = Receiver::attach_when_serving("/tmp/share".as_ref())?;
loop {
    match receiver.next() {
        Received::Account(account) => {
            println!("{} {} {}", account.pubkey, account.slot, account.data.len())
        }
        Received::Idle => receiver.park(),
        Received::Ended => break,
        missed => eprintln!("{missed:?}"),
    }
}
```

[`examples/ring.rs`](examples/ring.rs) is the complete program.

## Reading from another machine

With [`hydrant-rdma`](../hydrant-rdma), a program on another machine follows the same journal through a ring the daemon fills with RDMA writes. Build the daemon with the `rdma` feature (Linux, `libibverbs.so.1`) and give it the address of its RDMA interface beside `--share-dir`:

```
cargo build --release -p hydrant-solana --features rdma
./target/release/hydrant-solana --events-dir <ledger>/events --listen 127.0.0.1:10000 --share-dir /run/hydrant --rdma-listen 192.168.1.5:9300
```

The reader differs from the same-machine one by its first line:

```rust
let mut receiver = Receiver::over(Remote::connect("192.168.1.5:9300")?);
```

`cargo run --release -p hydrant-solana --example rdma -- receive 192.168.1.5:9300` prints the accounts. Secrets, pacing, metrics and restarts: [Exporting over RDMA](docs/running.md#exporting-over-rdma). [`examples/rdma.rs`](examples/rdma.rs) is the complete reader, and its `export` shows the exporter as library code for a program of your own.

## Documentation

- [docs/running.md](docs/running.md): flags, TLS, journal sizing, metrics, restarts.
- [docs/grpc.md](docs/grpc.md): what the gRPC server supports.
- [docs/architecture.md](docs/architecture.md): how the daemon works.
- [docs/benchmarks.md](docs/benchmarks.md): measurements.
