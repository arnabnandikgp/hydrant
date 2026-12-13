use {
    crate::event::Message,
    hydrant_grpc::client::Client,
    std::{error::Error, net::SocketAddr},
    tokio::runtime::Builder,
};

pub fn receive(server: SocketAddr) -> Result<(), Box<dyn Error>> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let mut client = Client::<Message>::connect(&format!("http://{server}")).await?;
        let mut updates = client.subscribe(None).await?;
        loop {
            match updates.next().await {
                Ok(Some(update)) => {
                    println!("{} {}", update.header.id, update.payload.escape_ascii())
                }
                Ok(None) => return Ok(()),
                Err(closed) => {
                    eprintln!("{closed}");
                    return Ok(());
                }
            }
        }
    })
}
