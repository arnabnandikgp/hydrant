use {
    crate::event::Message,
    grpc_hydrant::client::{Client, Closed},
    std::{error::Error, net::SocketAddr},
    tokio::runtime::Builder,
};

pub fn receive(server: SocketAddr) -> Result<(), Box<dyn Error>> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(print_updates(format!("http://{server}")))
}

async fn print_updates(server: String) -> Result<(), Box<dyn Error>> {
    let mut client = Client::<Message>::connect(&server).await?;
    let mut updates = client.subscribe(None).await?;
    loop {
        match updates.next().await {
            Ok(Some(update)) => println!("{} {}", update.header.id, update.payload.escape_ascii()),
            Ok(None) => return Ok(()),
            Err(Closed {
                resume: Some(resume),
                ..
            }) => {
                eprintln!("closed, resume at {resume}");
                return Ok(());
            }
            Err(Closed { status, .. }) => {
                eprintln!("closed: {}", status.message());
                return Ok(());
            }
        }
    }
}
