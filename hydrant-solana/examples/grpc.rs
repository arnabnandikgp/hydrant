//! Prints every account update a daemon serves over Yellowstone gRPC, from a slot if one is given.
use {
    clap::Parser,
    solana_pubkey::Pubkey,
    std::error::Error,
    tokio::runtime::Builder,
    tokio_stream::once,
    yellowstone_grpc_proto::geyser::{
        SubscribeRequest, SubscribeRequestFilterAccounts, geyser_client::GeyserClient,
        subscribe_update::UpdateOneof,
    },
};

const DEFAULT_ADDRESS: &str = "http://127.0.0.1:10000";
const LARGEST_MESSAGE: usize = 64 << 20;

#[derive(Parser)]
struct Args {
    #[arg(default_value = DEFAULT_ADDRESS)]
    address: String,
    slot: Option<u64>,
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    receive(args.address, args.slot)
}

fn receive(address: String, slot: Option<u64>) -> Result<(), Box<dyn Error>> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let client = GeyserClient::connect(address).await?;
        let mut client = client.max_decoding_message_size(LARGEST_MESSAGE);
        let request = SubscribeRequest {
            accounts: [("all".to_owned(), SubscribeRequestFilterAccounts::default())].into(),
            from_slot: slot,
            ..Default::default()
        };
        let mut updates = client.subscribe(once(request)).await?.into_inner();
        while let Some(update) = updates.message().await? {
            if let Some(UpdateOneof::Account(account)) = update.update_oneof
                && let Some(info) = account.account
            {
                println!(
                    "{} {} {} {}",
                    Pubkey::try_from(info.pubkey.as_slice())?,
                    account.slot,
                    info.write_version,
                    info.data.len()
                );
            }
        }
        Ok(())
    })
}
