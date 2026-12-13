use {
    super::{Lane, Publishable, RingPlan, Stream},
    agave_event_system::{
        CreateEventSystemError, CreateStreamError, EventSystem,
        stream_policy::{ParseStreamFilterError, StreamPolicy},
    },
    std::{error::Error, fmt, path::Path},
};

/// Why a stream could not be created for publishing.
///
/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum PublishError {
    /// The events directory could not be opened as an event system.
    EventSystem(CreateEventSystemError),
    /// The stream's name could not be made the policy that enables the stream.
    Policy(ParseStreamFilterError),
    /// The stream could not be created in the events directory.
    Stream(CreateStreamError),
}

impl fmt::Display for PublishError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EventSystem(error) => write!(out, "cannot open the events directory: {error}"),
            Self::Policy(error) => write!(out, "cannot enable the stream: {error}"),
            Self::Stream(error) => write!(out, "cannot create the stream: {error}"),
        }
    }
}

impl Error for PublishError {}

/// A stream created in an events directory and enabled, together with the event system that holds it. It must outlive the lanes taken from it, so a [`Publisher`](crate::Publisher) keeps a share of it beside its lane.
pub struct PublishedStream<E: Publishable> {
    stream: Stream<E>,
    _system: EventSystem,
}

impl<E: Publishable> PublishedStream<E> {
    /// Opens `events_dir` as an event system, enables the stream of `E` in it and creates the stream with the config of `plan`.
    ///
    /// # Errors
    ///
    /// A [`PublishError`] that names the step that failed.
    pub fn create(events_dir: &Path, plan: RingPlan) -> Result<Self, PublishError> {
        let system = EventSystem::new(events_dir).map_err(PublishError::EventSystem)?;
        let policy = E::STREAM
            .as_str()
            .parse::<StreamPolicy>()
            .map_err(PublishError::Policy)?;
        system.set_stream_policy(policy);
        let stream =
            Stream::create(&system, plan.stream_config::<E>()).map_err(PublishError::Stream)?;
        Ok(Self {
            stream,
            _system: system,
        })
    }

    /// A lane of the stream, or `None` when every lane of the plan is taken.
    pub fn try_lane(&self) -> Option<Lane<E>> {
        self.stream.try_lane()
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::ring::toy::{ScratchDir, Toy, ToyHeader},
        std::time::Duration,
    };

    const PLAN: RingPlan = RingPlan {
        publishing_threads: 2,
        peak_cells_per_second: 1_000,
        worst_reader_stall: Duration::from_millis(100),
    };

    #[test]
    fn a_stream_created_from_a_plan_hands_out_one_lane_per_publishing_thread() {
        let scratch = ScratchDir::new("published");
        let published = PublishedStream::<Toy>::create(&scratch.path, PLAN).unwrap();
        let mut lanes: Vec<_> = (0..PLAN.publishing_threads)
            .map(|_| published.try_lane().unwrap())
            .collect();
        lanes[0]
            .publish(&ToyHeader { key: 0, version: 1 }, b"x")
            .unwrap();
    }
}
