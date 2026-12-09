mod event;
mod publish;
mod receive;

use {
    clap::Parser,
    event::Message,
    grpc_hydrant::Server,
    std::{error::Error, net::SocketAddr, path::PathBuf},
};

fn main() -> Result<(), Box<dyn Error>> {
    let command = Command::parse();
    if !cfg!(target_os = "linux") {
        eprintln!("warning: the event system is a no-op off Linux; nothing reaches a reader");
    }
    command.run()
}

#[derive(Parser)]
enum Command {
    /// Publish a message every 100 ms
    Publish {
        /// Events directory
        events: PathBuf,
    },
    /// Serve every message to every gRPC client until Ctrl-C
    Serve {
        /// Events directory
        events: PathBuf,
        /// Address to listen on
        listen: SocketAddr,
    },
    /// Connect to a server and print every message
    Receive {
        /// Address of the server
        server: SocketAddr,
    },
}

impl Command {
    fn run(self) -> Result<(), Box<dyn Error>> {
        match self {
            Self::Publish { events } => publish::publish(&events),
            Self::Serve { events, listen } => {
                Server::<Message>::serve(&events, listen)?;
                Ok(())
            }
            Self::Receive { server } => receive::receive(server),
        }
    }
}
