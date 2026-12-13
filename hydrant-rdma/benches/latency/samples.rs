const TOUCHED: u64 = u64::MAX;
const NANOS_PER_MICRO: f64 = 1_000.0;
const PER_TEN_THOUSAND: usize = 10_000;
const QUANTILES: [(&str, usize); 4] = [
    ("p50", 5_000),
    ("p90", 9_000),
    ("p99", 9_900),
    ("p99.9", 9_990),
];

pub struct Samples {
    latencies_ns: Vec<u64>,
    dropped: u64,
}

impl Samples {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            latencies_ns: prefaulted(capacity),
            dropped: 0,
        }
    }

    pub fn record(&mut self, latency_ns: u64) {
        match self.latencies_ns.len() < self.latencies_ns.capacity() {
            true => self.latencies_ns.push(latency_ns),
            false => self.dropped += 1,
        }
    }

    pub fn print(&mut self, label: &str) {
        self.latencies_ns.sort_unstable();
        let mut line = format!("{label} count={}", self.latencies_ns.len());
        for (name, rank) in QUANTILES {
            line += &format!(" {name}={}", self.micros_at(rank));
        }
        line += &format!(" max={}", self.micros_at(PER_TEN_THOUSAND));
        line += &format!(" dropped={}", self.dropped);
        println!("{line}");
    }

    fn micros_at(&self, rank: usize) -> String {
        let count = self.latencies_ns.len();
        if count == 0 {
            return "-".into();
        }
        let index = (count * rank).div_ceil(PER_TEN_THOUSAND).max(1) - 1;
        format!("{:.1}", self.latencies_ns[index] as f64 / NANOS_PER_MICRO)
    }
}

fn prefaulted(capacity: usize) -> Vec<u64> {
    let mut latencies = vec![TOUCHED; capacity];
    latencies.clear();
    latencies
}
