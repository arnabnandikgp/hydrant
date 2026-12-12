use {
    std::{
        task::{Context, Poll},
        time::Duration,
    },
    tokio::time::{Instant, Interval, MissedTickBehavior, interval_at},
};

const TICKS_PER_PING_INTERVAL: u32 = 4;
const SHORTEST_PERIOD: Duration = Duration::from_nanos(1);

/// The interval at which a ticking shard pings each session, a quarter of which is the period at which it looks for stalled ones.
pub struct Tick {
    ping_interval: Duration,
}

impl Tick {
    /// A tick with this ping interval. An interval too long for the clock to count never ticks.
    pub fn new(ping_interval: Duration) -> Self {
        Self { ping_interval }
    }

    fn period(&self) -> Duration {
        (self.ping_interval / TICKS_PER_PING_INTERVAL).max(SHORTEST_PERIOD)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Ping {
    Off,
    Idle { ticks: u32 },
    Due,
}

pub(super) enum Beat {
    Raised,
    Held,
}

impl Ping {
    pub const FRESH: Self = Self::Idle { ticks: 0 };

    pub fn on_tick(&mut self) -> Beat {
        match *self {
            Self::Idle { ticks } if ticks + 1 >= TICKS_PER_PING_INTERVAL => {
                *self = Self::Due;
                Beat::Raised
            }
            Self::Idle { ticks } => {
                *self = Self::Idle { ticks: ticks + 1 };
                Beat::Held
            }
            Self::Off | Self::Due => Beat::Held,
        }
    }

    pub fn take_due(&mut self) -> bool {
        let due = *self == Self::Due;
        if due {
            *self = Self::FRESH;
        }
        due
    }
}

pub(super) struct Ticker {
    interval: Option<Interval>,
}

impl Ticker {
    pub fn start(tick: Tick) -> Self {
        Self::every(tick.period())
    }

    /// A period too long for the clock to count never ticks: the first ping the shard owes each session is still sent, and after it no session is pinged or evicted as stalled.
    fn every(period: Duration) -> Self {
        let interval = Instant::now().checked_add(period).map(|first| {
            let mut interval = interval_at(first, period);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            interval
        });
        Self { interval }
    }

    pub fn poll_tick(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.interval {
            Some(interval) => interval.poll_tick(cx).map(drop),
            None => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ping_interval_too_short_to_divide_still_has_a_period_a_timer_accepts() {
        assert_eq!(Tick::new(Duration::ZERO).period(), SHORTEST_PERIOD);
        assert_eq!(Tick::new(Duration::from_nanos(3)).period(), SHORTEST_PERIOD);
        assert_eq!(
            Tick::new(Duration::from_secs(4)).period(),
            Duration::from_secs(1)
        );
    }

    #[tokio::test]
    async fn a_ping_interval_too_long_for_the_clock_to_count_never_ticks() {
        let mut ticker = Ticker::every(Duration::MAX);

        let ticked = ticker.poll_tick(&mut Context::from_waker(std::task::Waker::noop()));

        assert!(ticked.is_pending());
    }
}
