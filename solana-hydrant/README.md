# solana-hydrant

A daemon built on [hydrant](../README.md) that serves a Solana validator's account updates from outside the validator, in place of the Yellowstone geyser plugin.

The validator writes each update once into a shared-memory ring. The daemon reads the ring and serves the updates over gRPC to clients anywhere and through a shared ring to programs on the validator's machine. An [`rdma-hydrant`](../rdma-hydrant) exporter next to the daemon serves readers on other machines.

## Against the geyser plugin

A client reads the validator's account updates in one of three ways:

| Way | Where the client runs |
|---|---|
| shared ring | on the validator's machine |
| RDMA | on another machine with an RDMA NIC |
| gRPC | anywhere |

### Latency

From publish to the client holding the update, p50 / p99. Every client gets every update. The shared ring column is a reader that spins on its own core. A gRPC figure is that of the first client to connect.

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
| gRPC | level at 2 clients, 1.3x to 1.5x faster at 16, 1.9x at 1,000 (first client; see below) | |
| RDMA | 1.5x faster with one reader against the plugin's two clients, 1.3x at 16, 1.6x at 1,000 | one thread serves every reader |

Publishing costs the validator 216 ns per update with one client. The plugin costs it 826 ns with one client and 528 ns with 16. hydrant serves clients outside the validator; the plugin serves them inside it.

### How it was measured

- One machine, one run of 330 s per cell.
- RDMA ran through one NIC's loopback, so every reader's bytes cross that NIC. gRPC on the same machine never touches a NIC. That is why gRPC is ahead of RDMA at 256 readers here.
- The mainnet-shaped load stops at 16 clients. At 256 it is 14 GB/s, more than the machine moves.
- The shared ring column is a spinning reader, which holds a core. A sleeping reader holds none and reads 9 µs / 124 µs at 2 clients on the mainnet-shaped load, and 237 µs / 325 µs among 1,000 on the light load. The measurements carry both to 1,000 readers.
- These runs predate serving gRPC clients in rotation. Then the first client to connect was always served first: at 1,000 clients it read 680 µs at the median and the last to connect 1,894 µs. The daemon now starts each update one client later. The figures have not been measured again.
- The RDMA row at 2 clients is one remote reader, beside a shared-ring reader.
- Every figure: [measurements](docs/benchmarks.md).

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

On Linux the `solana-rdma` example links `libibverbs.so.1` (package `libibverbs1` on Debian and Ubuntu). The daemon and the other examples do not need it.

Serve the bundled capture and read it. This works on any platform. Start a client once the daemon prints `listening on 127.0.0.1:10000`. The first `cargo run` of the daemon builds it again for some seconds, and a client started before that line is refused the connection.

```
cargo run --release -p solana-hydrant -- --capture solana-hydrant/tests/fixtures/capture-small.bin --pace max --wait-for 1
cargo run --release -p solana-hydrant --example solana-grpc
```

Serve live updates on Linux. `publish` stands in for a validator. It creates the stream and refuses a directory that already holds one, so remove `/tmp/events` before publishing again:

```
cargo run --release -p solana-hydrant --example publish -- /tmp/events
cargo run --release -p solana-hydrant -- --events-dir /tmp/events --listen 127.0.0.1:10000 --share-dir /tmp/share
cargo run --release -p solana-hydrant --example solana-grpc               # gRPC client
cargo run --release -p solana-hydrant --example solana-ring -- /tmp/share # same-machine reader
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
let mut receiver = Receiver::over(Remote::connect("192.168.1.5:9300")?);
```

[`examples/rdma.rs`](examples/rdma.rs) is the complete program: `export` runs next to the daemon and `receive` prints accounts on the other machine.

## Documentation

- [docs/running.md](docs/running.md): flags, TLS, journal sizing, metrics, restarts.
- [docs/grpc.md](docs/grpc.md): what the gRPC server supports.
- [docs/architecture.md](docs/architecture.md): how the daemon works.
- [docs/benchmarks.md](docs/benchmarks.md): measurements.
