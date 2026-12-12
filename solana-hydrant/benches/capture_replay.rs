//! Runs a capture through the in-process pipeline at full speed and prints its report.
#[path = "support/mod.rs"]
mod support;

use {
    clap::Parser,
    hydrant::shard::{Close, ShardReport},
    solana_hydrant::bench::{CaptureSource, PipelineConfig, run_pipeline},
    std::{
        fmt, io,
        num::NonZeroUsize,
        path::{Path, PathBuf},
        process::ExitCode,
    },
};

#[derive(Parser)]
struct Cli {
    capture: PathBuf,
    #[arg(long, default_value = "1")]
    shards: NonZeroUsize,
}

fn main() -> ExitCode {
    let cli = support::parse::<Cli>();
    match replay(&cli.capture, cli.shards.get()) {
        Ok(replay) => {
            println!("{replay}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn replay(path: &Path, shards: usize) -> io::Result<Replay> {
    let source = CaptureSource::open(path)?;
    let config = PipelineConfig {
        shards,
        ..PipelineConfig::default()
    };
    let report = run_pipeline(source, config, |event| event.payload.len() as u64)?;
    Ok(Replay {
        accounts: report.received[0].len() as u64,
        bytes: report.received[0].iter().sum(),
        seconds: report.elapsed.as_secs_f64(),
        gaps: report.pump.gaps(),
        pumped: report.pump.events,
        cells: report.observer.pump().cells,
        lost: report.pump.lost,
        retained: report.observer.retained_records(),
        closed: report.closed,
        shards: report.shards,
    })
}

impl fmt::Display for Replay {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(out, "accounts delivered to session: {}", self.accounts)?;
        writeln!(out, "accounts pumped:               {}", self.pumped)?;
        writeln!(out, "cells read:                    {}", self.cells)?;
        writeln!(out, "elapsed:                       {:.3} s", self.seconds)?;
        writeln!(
            out,
            "accounts/s:                    {:.0}",
            self.accounts as f64 / self.seconds
        )?;
        writeln!(
            out,
            "MB/s:                          {:.1}",
            self.bytes as f64 / 1e6 / self.seconds
        )?;
        writeln!(out, "gaps:                          {}", self.gaps)?;
        writeln!(out, "lost accounts:                 {}", self.lost)?;
        writeln!(out, "journal records at end:        {}", self.retained)?;
        write!(out, "session closed:                {:?}", self.closed[0])?;
        for (index, (shard, closed)) in self.shards.iter().zip(&self.closed).enumerate() {
            write!(
                out,
                "\nshard {index}: delivered {} overruns {} closed {closed:?}",
                shard.delivered, shard.overruns
            )?;
        }
        Ok(())
    }
}

struct Replay {
    accounts: u64,
    bytes: u64,
    seconds: f64,
    gaps: u64,
    pumped: u64,
    cells: u64,
    lost: u64,
    retained: u64,
    closed: Vec<Close>,
    shards: Vec<ShardReport>,
}
