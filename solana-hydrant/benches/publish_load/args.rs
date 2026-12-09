use {
    clap::{Parser, ValueEnum},
    std::{
        path::{Path, PathBuf},
        time::Duration,
    },
};

const DEFAULT_RATE: u64 = 10_000;
const DEFAULT_SIZE: usize = 200;
const DEFAULT_BIG_SIZE: usize = 1 << 20;

#[derive(Clone, Copy, ValueEnum)]
pub enum Pace {
    Max,
    Realtime,
}

pub struct Load {
    pub rate: u64,
    pub size: usize,
    pub big_every: Option<Duration>,
    pub big_size: usize,
    pub secs: Option<u64>,
}

pub enum Source {
    Synthetic(Load),
    Capture { path: PathBuf, pace: Pace },
}

#[derive(Parser)]
pub struct Args {
    #[arg(long)]
    events_dir: PathBuf,
    #[arg(long)]
    capture: Option<PathBuf>,
    #[arg(long, value_enum, default_value = "realtime")]
    pace: Pace,
    #[arg(long, default_value_t = DEFAULT_RATE, value_parser = clap::value_parser!(u64).range(1..))]
    rate: u64,
    #[arg(long, default_value_t = DEFAULT_SIZE)]
    size: usize,
    #[arg(long, value_name = "ms")]
    big_every: Option<u64>,
    #[arg(long, default_value_t = DEFAULT_BIG_SIZE)]
    big_size: usize,
    #[arg(long)]
    secs: Option<u64>,
}

impl Args {
    pub fn events_dir(&self) -> &Path {
        &self.events_dir
    }

    pub fn source(self) -> Source {
        match self.capture {
            Some(path) => Source::Capture {
                path,
                pace: self.pace,
            },
            None => Source::Synthetic(Load {
                rate: self.rate,
                size: self.size,
                big_every: self.big_every.map(Duration::from_millis),
                big_size: self.big_size,
                secs: self.secs,
            }),
        }
    }
}
