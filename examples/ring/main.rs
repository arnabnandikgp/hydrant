mod event;
mod publish;
mod receive;

use {
    clap::Parser,
    std::{error::Error, path::PathBuf},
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
    /// Print every message received
    Receive {
        /// Events directory
        events: PathBuf,
    },
}

impl Command {
    fn run(self) -> Result<(), Box<dyn Error>> {
        match self {
            Self::Publish { events } => publish::publish(&events),
            Self::Receive { events } => receive::receive(&events),
        }
    }
}
