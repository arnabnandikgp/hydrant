//! Publishes a synthetic load or a capture into an events directory, in place of a validator.
#[path = "../support/mod.rs"]
mod support;

mod account_publisher;
mod args;
mod replay;
mod synthetic;

use hydrant_solana::{account_event, bench};

use {
    account_event::AccountPublisher,
    args::{Args, Source},
    std::process::ExitCode,
};

fn main() -> ExitCode {
    let args = support::parse::<Args>();
    if !cfg!(target_os = "linux") {
        eprintln!("warning: the event system is a no-op off Linux; nothing reaches a reader");
    }
    match run(args) {
        Ok(sent) => {
            println!("{sent}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Args) -> Result<account_publisher::Sent, Box<dyn std::error::Error>> {
    let mut publisher = AccountPublisher::create(args.events_dir())?;
    match args.source() {
        Source::Synthetic(load) => Ok(synthetic::run(&mut publisher, &load)),
        Source::Capture { path, pace } => Ok(replay::run(&mut publisher, &path, pace)?),
    }
}
