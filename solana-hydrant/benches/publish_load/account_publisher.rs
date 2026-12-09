use {
    agave_event_system::publisher::PublishError,
    std::{fmt, time::Instant},
};

pub struct Sent {
    started: Instant,
    published: u64,
    dropped: u64,
    bytes: u64,
}

impl Sent {
    pub fn start() -> Self {
        Self {
            started: Instant::now(),
            published: 0,
            dropped: 0,
            bytes: 0,
        }
    }

    pub fn record(&mut self, outcome: Result<(), PublishError>, data_len: usize) {
        match outcome {
            Ok(()) => {
                self.published += 1;
                self.bytes += data_len as u64;
            }
            Err(_) => self.dropped += 1,
        }
    }
}

impl fmt::Display for Sent {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seconds = self.started.elapsed().as_secs_f64();
        write!(
            out,
            "published {} accounts ({:.1} MB of data) in {seconds:.2} s, dropped {}",
            self.published,
            self.bytes as f64 / 1e6,
            self.dropped
        )
    }
}
