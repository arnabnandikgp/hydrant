mod event;
mod publish;
mod receive;

use {
    clap::Parser,
    event::Message,
    hydrant::Pumped,
    rdma_hydrant::{Exporter, Pace},
    std::{
        error::Error,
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
    },
    /// Connect to an exporter and print every message
    Receive {
        /// Address of the exporter
        server: SocketAddr,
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
            } => serve(&events, &share, listen, pace),
            Self::Receive { server } => receive::receive(server),
        }
    }
}

fn serve(
    events: &Path,
    share: &Path,
    listen: SocketAddr,
    pace: Pace,
) -> Result<(), Box<dyn Error>> {
    let _pumped = Pumped::shared::<Message>(events, share)?;
    Exporter::<Message>::bind(share, listen)?.serve(pace)?;
    Ok(())
}
