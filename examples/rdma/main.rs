mod event;
mod publish;
mod receive;

use {
    clap::Parser,
    event::Message,
    hydrant::Pumped,
    rdma_hydrant::{Exporter, Pace, Secret},
    std::{
        error::Error,
        io,
        net::SocketAddr,
        path::{Path, PathBuf},
    },
};

fn main() -> Result<(), Box<dyn Error>> {
    let command = Command::parse();
    if !cfg!(target_os = "linux") {
        eprintln!("warning: RDMA and the event system are Linux only");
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
    /// Share every message in a journal and export it to RDMA readers until Ctrl-C
    Serve {
        /// Events directory
        events: PathBuf,
        /// Directory to share the journal in
        share: PathBuf,
        /// Local address of the RDMA interface to listen on
        listen: SocketAddr,
        /// Spin for the lowest latency, or park when idle to give the core up
        #[arg(value_name = "spin|park", default_value = "park")]
        pace: Pace,
        /// File of 64 hex characters or 32 bytes that every reader must prove it holds
        #[arg(long)]
        secret_file: Option<PathBuf>,
    },
    /// Connect to an exporter and print every message
    Receive {
        /// Address of the exporter
        server: SocketAddr,
        /// File of the secret the exporter was given, to prove it and to make the exporter prove it
        #[arg(long)]
        secret_file: Option<PathBuf>,
    },
}

impl Command {
    fn run(self) -> Result<(), Box<dyn Error>> {
        match self {
            Self::Publish { events } => publish::publish(&events),
            Self::Serve {
                events,
                share,
                listen,
                pace,
                secret_file,
            } => serve(&events, &share, listen, pace, secret(secret_file)?),
            Self::Receive {
                server,
                secret_file,
            } => receive::receive(server, secret(secret_file)?),
        }
    }
}

fn serve(
    events: &Path,
    share: &Path,
    listen: SocketAddr,
    pace: Pace,
    secret: Option<Secret>,
) -> Result<(), Box<dyn Error>> {
    let _pumped = Pumped::shared::<Message>(events, share)?;
    let mut binding = Exporter::<Message>::binding(share);
    if let Some(secret) = &secret {
        binding = binding.secret(secret);
    }
    binding.bind(listen)?.serve(pace)?;
    Ok(())
}

fn secret(file: Option<PathBuf>) -> io::Result<Option<Secret>> {
    file.map(Secret::from_file).transpose()
}
