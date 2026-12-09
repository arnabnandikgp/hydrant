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
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(subscribe(args.address))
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
