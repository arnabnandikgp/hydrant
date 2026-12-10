# solana-hydrant

A daemon built on [hydrant](../README.md) that serves a Solana validator's account updates from outside the validator, in place of the Yellowstone geyser plugin.

The validator writes each update once into a shared-memory ring. The daemon reads the ring and serves the updates over gRPC and to programs on the same machine.

## Features

- Yellowstone gRPC format. Existing clients work unmodified.
- Replay from a slot with `from_slot`.
- A slow or crashed client costs the validator nothing.
- The daemon restarts without restarting the validator.
- Programs on the validator's machine can read updates straight from shared memory.

It serves account updates at processed commitment. It does not serve slots, transactions or blocks.

## Performance

Against the geyser plugin, on the same machine and the same load:

- The validator spends **3.8x less time** per update: 216 ns instead of 826 ns.
- With 16 clients, p99 latency is **3x lower over gRPC** and **19x lower over the shared ring**.
- Serving 16 clients takes **45% less CPU over gRPC**, and 0.05 cores over the shared ring.

hydrant serves the same updates three ways. gRPC is for clients anywhere. The shared ring is for programs on the validator's machine, which read the updates straight from shared memory. RDMA is for a few readers on other machines that each have a core to spend.

| | geyser plugin | hydrant gRPC | hydrant shared ring | hydrant RDMA |
|---|---|---|---|---|
| validator thread, per update | 826 ns | 216 ns | 216 to 267 ns | not measured |
| 1 client, p50 | 17.2 µs | 19.4 µs | **8.1 µs** | 11.9 µs |
| 1 client, p99 | 320 µs | 203 µs | **121 µs** | 206 µs |
| 16 clients, p50 | 41.6 µs | 27.6 µs | **12.6 µs** | not measured |
| 16 clients, p99 | 6,125 µs | 2,036 µs | **322 µs** | not measured |
| 16 clients, p99.9 | 11,508 µs | 3,157 µs | **875 µs** | not measured |
| serving CPU, 16 clients | 1.36 cores | 0.74 cores | **0.05 cores** | not measured |

The RDMA column is one reader with a spinning exporter, measured through the loopback of one NIC: no cable, no switch and no second machine. More in [`rdma-hydrant`](../rdma-hydrant/README.md#performance).

Full tables, method and the cause of each figure: [docs/benchmarks.md](docs/benchmarks.md).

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
use {
    solana_pubkey::Pubkey,
    std::{env, error::Error},
    tokio::runtime::Builder,
    tokio_stream::once,
    yellowstone_grpc_proto::geyser::{
        SubscribeRequest, SubscribeRequestFilterAccounts, geyser_client::GeyserClient,
        subscribe_update::UpdateOneof,
    },
};

const DEFAULT_ADDRESS: &str = "http://127.0.0.1:10000";
const LARGEST_MESSAGE: usize = 64 << 20;

fn main() -> Result<(), Box<dyn Error>> {
    let address = env::args().nth(1).unwrap_or(DEFAULT_ADDRESS.to_owned());
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(subscribe(address))
}

async fn subscribe(address: String) -> Result<(), Box<dyn Error>> {
    let client = GeyserClient::connect(address).await?;
    let request = SubscribeRequest {
        accounts: [("all".to_owned(), SubscribeRequestFilterAccounts::default())].into(),
        ..Default::default()
    };
    let mut client = client.max_decoding_message_size(LARGEST_MESSAGE);
    let mut updates = client.subscribe(once(request)).await?.into_inner();
    while let Some(update) = updates.message().await? {
        if let Some(UpdateOneof::Account(account)) = update.update_oneof
            && let Some(info) = account.account
        {
            let pubkey = Pubkey::try_from(info.pubkey.as_slice())?;
            println!("{pubkey} {} {}", account.slot, info.data.len());
        }
    }
    Ok(())
}
```

[`examples/grpc.rs`](examples/grpc.rs) is this program.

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

With [`rdma-hydrant`](../rdma-hydrant), a program on another machine follows the same journal through a ring the exporter fills with RDMA writes. [`examples/rdma.rs`](examples/rdma.rs) runs the exporter next to the daemon and prints accounts on the other machine.

## Documentation

- [docs/running.md](docs/running.md): flags, TLS, journal sizing, metrics, restarts.
- [docs/grpc.md](docs/grpc.md): what the gRPC server supports.
- [docs/architecture.md](docs/architecture.md): how the daemon works.
- [docs/benchmarks.md](docs/benchmarks.md): measurements.
