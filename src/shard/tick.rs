use {
    std::{
        task::{Context, Poll},
        time::Duration,
    },
    tokio::time::{Instant, Interval, MissedTickBehavior, interval_at},
};

const TICKS_PER_PING_INTERVAL: u32 = 4;
const SHORTEST_PERIOD: Duration = Duration::from_nanos(1);

pub struct Tick {
    ping_interval: Duration,
}

impl Tick {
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
    interval: Interval,
}

impl Ticker {
    pub fn start(tick: Tick) -> Self {
        let period = tick.period();
        let mut interval = interval_at(Instant::now() + period, period);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self { interval }
    }

    pub fn poll_tick(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.interval.poll_tick(cx).map(drop)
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
}
