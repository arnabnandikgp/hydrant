use std::str::FromStr;

const SPIN: &str = "spin";
const PARK: &str = "park";

/// How an exporter's serving thread waits when it has nothing to send. It parses from `spin` and `park`. A later version may add a variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Pace {
    /// Never sleeps: one core stays busy, for the lowest latency.
    Spinning,
    /// Spins for 12 µs after the last event, then sleeps until the journal moves. It does not sleep while the device owes it a completion: a write to a reader, or the read of how much a reader whose ring is full consumed, which it asks again until the reader made room. With no reader at the head it sleeps on the journal of the reader that started from a slot last. While it serves no reader whose journal still runs, because none is connected or their journals ended, it sleeps until a reader arrives instead, for at most 20 ms at a time.
    Parking,
}

impl FromStr for Pace {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            SPIN => Ok(Self::Spinning),
            PARK => Ok(Self::Parking),
            other => Err(format!("{other} is neither {SPIN} nor {PARK}")),
        }
    }
}
