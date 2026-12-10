# solana-hydrant

A daemon built on [hydrant](../README.md) that serves a Solana validator's account updates from outside the validator, in place of the Yellowstone geyser plugin.

The validator writes each update once into a shared-memory ring. The daemon reads the ring and serves the updates three ways: over gRPC to clients anywhere, through a shared ring to programs on the validator's machine, and over RDMA to a reader on another machine.

## Against the geyser plugin

| Your reader is | Use | Against the geyser plugin |
|---|---|---|
| many clients, anywhere | **gRPC** | **3x lower p99** at 16 clients, **9x lower** at 1,000 |
| on the validator's machine | **shared ring** | **2x faster**: 8 µs against 17 µs |
| on another machine | **RDMA** | **1.4x faster**: 12 µs against 17 µs |

With any of the three, the validator spends **3.8x less time per update**: 216 ns against 826 ns.

With a single gRPC client the plugin's median is 2 µs ahead; hydrant's p99 is lower at every client count.

<details>
<summary>All the numbers</summary>

| | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| 1 client, p50 / p99 | 17.2 / 320 µs | 19.4 / 203 µs | 8.1 / 121 µs | 11.9 / 206 µs |
| 16 clients, p50 / p99 | 41.6 / 6,125 µs | 27.6 / 2,036 µs | 12.6 / 322 µs | one reader per machine |
| 1,000 clients, p50 / p99 | 7.4 / 184 ms | 1.9 / 21 ms | | |
| validator thread, per update | 826 ns | 216 ns | 216 to 267 ns | 221 ns |
| serving CPU, 16 clients | 1.36 cores | 0.74 cores | 0.05 cores | 1 core per reader, 0.06 if the exporter parks |

- Same machine and same load for every column; latency runs from the validator's publish to the client.
- The 1 and 16 client rows are a synthetic Solana mainnet shape, about 9,300 updates a second. The 1,000 client row is a local validator cluster at about 800 updates a second, on an earlier build.
- RDMA is measured through the loopback of one NIC, with no second machine.

</details>

Full tables, method and the cause of each figure: [docs/benchmarks.md](docs/benchmarks.md).

## Features

- Yellowstone gRPC format. Existing clients work unmodified.
- Replay from a slot with `from_slot`.
- A slow or crashed client costs the validator nothing.
- The daemon restarts without restarting the validator.
- Programs on the validator's machine can read updates straight from shared memory.

It serves account updates at processed commitment. It does not serve slots, transactions or blocks.

## Quick start

Build from the repository root (Rust 1.98.1 or later):

```
cargo build --release --workspace --bins --examples
cd target/release
```

Serve the bundled capture and read it. This works on any platform:

```
./solana-hydrant --capture ../../solana-hydrant/tests/fixtures/capture-small.bin --pace max --wait-for 1
./examples/grpc
```

Serve live updates on Linux. `publish` stands in for a validator:

```
./examples/publish /tmp/events
./solana-hydrant --events-dir /tmp/events --listen 127.0.0.1:10000 --share-dir /tmp/share
./examples/grpc               # gRPC client
./examples/ring /tmp/share    # same-machine reader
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
