# solana-hydrant

A daemon built on [hydrant](../README.md) that serves a Solana validator's account updates from outside the validator, in place of the Yellowstone geyser plugin.

The validator writes each update once into a shared-memory ring. The daemon reads the ring and serves the updates over gRPC to clients anywhere and through a shared ring to programs on the validator's machine. An [`rdma-hydrant`](../rdma-hydrant) exporter next to the daemon serves readers on other machines.

## Against the geyser plugin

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

All figures are measured on one machine. Every figure and how it was measured: [docs/benchmarks.md](docs/benchmarks.md).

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
cargo build --release -p solana-hydrant --bins --examples
```

Serve the bundled capture and read it. This works on any platform:

```
cargo run --release -p solana-hydrant -- --capture solana-hydrant/tests/fixtures/capture-small.bin --pace max --wait-for 1
cargo run --release -p solana-hydrant --example grpc
```

Serve live updates on Linux. `publish` stands in for a validator:

```
cargo run --release -p solana-hydrant --example publish -- /tmp/events
cargo run --release -p solana-hydrant -- --events-dir /tmp/events --listen 127.0.0.1:10000 --share-dir /tmp/share
cargo run --release -p solana-hydrant --example grpc               # gRPC client
cargo run --release -p solana-hydrant --example ring -- /tmp/share # same-machine reader
```

## With a validator

Build `agave-validator` from the branch [`loocapro/hydrant-account-publisher`](https://github.com/loocapro/agave/tree/loocapro/hydrant-account-publisher) and start it with the stream on. It creates the ring in `<ledger>/events`.

```
AGAVE_EVENTS=accounts.update agave-validator --ledger <ledger> --account-update-stream …
./solana-hydrant --events-dir <ledger>/events --listen 127.0.0.1:10000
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
use solana_hydrant::{Received, Receiver};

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

With [`rdma-hydrant`](../rdma-hydrant), a program on another machine follows the same journal through a ring the exporter fills with RDMA writes. The reader differs from the same-machine one by its first line:

```rust
let mut receiver = Receiver::over(Remote::connect("192.168.1.5:9100")?);
```

[`examples/rdma.rs`](examples/rdma.rs) is the complete program: `export` runs next to the daemon and `receive` prints accounts on the other machine.

## Documentation

- [docs/running.md](docs/running.md): flags, TLS, journal sizing, metrics, restarts.
- [docs/grpc.md](docs/grpc.md): what the gRPC server supports.
- [docs/architecture.md](docs/architecture.md): how the daemon works.
- [docs/benchmarks.md](docs/benchmarks.md): measurements.
