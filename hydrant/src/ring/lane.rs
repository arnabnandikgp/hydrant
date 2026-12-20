use {
    super::{cell::Origin, chunks::ChunkView, publishable::Publishable},
    agave_event_system::{
        CreateStreamError, EventSystem, PublisherFactory, StreamConfig,
        event_metadata::monotonic_timestamp_ns,
        publisher::{PublishError, Publisher},
        wincode::WriteError,
    },
    std::{collections::hash_map::RandomState, hash::BuildHasher, mem},
};

/// A stream of the event system that carries `E`, for a caller that holds an event system of its own. [`PublishedStream`](super::PublishedStream) makes both.
pub struct Stream<E: Publishable>(PublisherFactory<ChunkView<E>>);

impl<E: Publishable> Stream<E> {
    /// Creates the stream named [`Publishable::STREAM`] in `system` with `config`, which is usually [`RingPlan::stream_config`](super::RingPlan::stream_config).
    ///
    /// # Errors
    ///
    /// The error of the event system.
    pub fn create(system: &EventSystem, config: StreamConfig) -> Result<Self, CreateStreamError> {
        system.create_stream(E::STREAM, config).map(Self)
    }

    /// One publisher slot of the stream as a lane, or `None` when every slot is taken. The lane draws a random nonce, by which the reader tells it from the lane of a publisher that ran before in the same slot.
    pub fn try_lane(&self) -> Option<Lane<E>> {
        Some(Lane {
            publisher: self.0.try_create_publisher()?,
            views: Vec::new(),
            nonce: RandomState::new().hash_one(()) as u32,
            seq: 0,
            horizon: 0,
            #[cfg(feature = "hop-timing")]
            sent: crate::hop::Hist::default(),
        })
    }
}

/// One publishing thread's slot of a ring.
///
/// It numbers its publishes, the refused ones too, and carries the number in every cell, so the reader counts exactly how many publishes it did not receive.
///
/// A publish refused for its length is numbered like one a full ring refused, although no cell of it was ever sent. That is decided, not an accident of the order: the caller held an update that its readers will never have, the error it gets back reaches none of them, and a gap is the only way a reader learns that what it holds is behind the publisher. So a gap counts every update the lane was asked to publish and did not deliver, whatever refused it, and its bound covers the position of each.
pub struct Lane<E: Publishable> {
    publisher: Publisher<ChunkView<E>>,
    views: Vec<ChunkView<E>>,
    nonce: u32,
    seq: u64,
    horizon: u64,
    #[cfg(feature = "hop-timing")]
    sent: crate::hop::Hist,
}

#[cfg(feature = "hop-timing")]
impl<E: Publishable> Drop for Lane<E> {
    fn drop(&mut self) {
        eprintln!("{}", self.sent.line("stamp->publish returned"));
    }
}

impl<E: Publishable> Lane<E> {
    /// Cuts `data` into cells, each with the header's wire and the lane's origin, and sends them as one batch. It never waits for the reader.
    ///
    /// # Errors
    ///
    /// `FailedToSend` when the ring has no room and `Serialization` when the data is longer than [`Publishable::LARGEST_UPDATE`]. The update is dropped either way, and the reader reports it as a `Dropped` gap ahead of the lane's next update.
    pub fn publish(&mut self, header: &E::Header, data: &[u8]) -> Result<(), PublishError> {
        self.attempt(header, data, |publisher, views| {
            publisher.publish_batch(views)
        })
    }

    /// Whether the stream's policy enables it. A publish to a stream that is not enabled is discarded, so a caller checks this first to skip building the update. It is always false off Linux.
    pub fn is_enabled(&mut self) -> bool {
        self.publisher.is_enabled()
    }

    fn attempt(
        &mut self,
        header: &E::Header,
        data: &[u8],
        send: impl FnOnce(&mut Publisher<ChunkView<E>>, &[ChunkView<E>]) -> Result<(), PublishError>,
    ) -> Result<(), PublishError> {
        // numbered before the length is checked, so that the reader counts an update refused for its length as dropped: see `Lane`
        let origin = self.next_origin(header);
        if E::chunks_for(data.len()) > E::MAX_CHUNKS as usize {
            return Err(oversized::<E>(data.len()));
        }
        let mut views = mem::take(&mut self.views);
        let stamp = monotonic_timestamp_ns();
        views.extend(ChunkView::split(header, data, origin, stamp));
        let sent = send(&mut self.publisher, &views);
        #[cfg(feature = "hop-timing")]
        self.sent.record(crate::hop::now().saturating_sub(stamp));
        views.clear();
        self.views = views;
        sent
    }

    fn next_origin(&mut self, header: &E::Header) -> Origin {
        self.horizon = self.horizon.max(E::position(header));
        let origin = Origin {
            nonce: self.nonce,
            seq: self.seq,
            horizon: self.horizon,
        };
        self.seq += 1;
        origin
    }
}

fn oversized<E: Publishable>(needed: usize) -> PublishError {
    PublishError::Serialization(WriteError::PreallocationSizeLimit {
        needed,
        limit: E::LARGEST_UPDATE,
    })
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::ring::{
            Cell,
            toy::{TOY_CONFIG, Toy, ToyHeader},
        },
        agave_event_system::wincode,
    };

    const HEADER: ToyHeader = ToyHeader { key: 1, version: 1 };

    fn lane() -> (Stream<Toy>, Lane<Toy>) {
        let stream = Stream::create(&EventSystem::stub(), TOY_CONFIG).unwrap();
        let lane = stream.try_lane().unwrap();
        (stream, lane)
    }

    fn origins(views: &[ChunkView<Toy>]) -> Vec<Origin> {
        views
            .iter()
            .map(|view| wincode::serialize(view).unwrap())
            .map(|bytes| Cell::<Toy>::decode(&bytes).unwrap().origin())
            .collect()
    }

    #[test]
    fn a_lane_can_move_between_threads() {
        fn assert_send<T: Send>() {}
        assert_send::<Lane<Toy>>();
    }

    #[test]
    fn every_attempt_advances_the_sequence_whatever_became_of_it() {
        let (_stream, mut lane) = lane();
        let nonce = lane.nonce;
        let mut seen = Vec::new();
        let outcomes: [fn() -> Result<(), PublishError>; 4] = [
            || Ok(()),
            || Err(PublishError::FailedToSend),
            || Err(PublishError::FailedToSend),
            || Ok(()),
        ];
        for outcome in outcomes {
            let sent = lane.attempt(&HEADER, b"data", |_, views| {
                seen.extend(origins(views));
                outcome()
            });
            assert_eq!(sent.is_ok(), outcome().is_ok());
        }
        let expected: Vec<_> = (0..4)
            .map(|seq| Origin {
                nonce,
                seq,
                horizon: 1,
            })
            .collect();
        assert_eq!(seen, expected);
    }

    #[test]
    fn the_horizon_is_the_largest_position_ever_attempted_rejected_attempts_included() {
        let (_stream, mut lane) = lane();
        let mut seen = Vec::new();
        for (version, outcome) in [
            (5, Ok(())),
            (3, Err(PublishError::FailedToSend)),
            (9, Err(PublishError::FailedToSend)),
            (4, Ok(())),
        ] {
            let header = ToyHeader { key: 1, version };
            let _ = lane.attempt(&header, b"data", |_, views| {
                seen.extend(origins(views));
                outcome
            });
        }
        let horizons: Vec<u64> = seen.iter().map(|origin| origin.horizon).collect();
        assert_eq!(horizons, [5, 5, 9, 9]);
    }

    #[test]
    fn a_disabled_stream_still_advances_the_sequence() {
        let (_stream, mut lane) = lane();
        assert!(!lane.is_enabled());
        for _ in 0..3 {
            lane.publish(&HEADER, b"data").unwrap();
        }
        assert_eq!(lane.seq, 3);
    }

    #[test]
    fn every_chunk_of_one_update_carries_the_same_origin() {
        let (_stream, mut lane) = lane();
        let data = vec![7; 3 * Toy::CHUNK_CAPACITY + 1];
        let mut seen = Vec::new();
        lane.attempt(&HEADER, &data, |_, views| {
            seen = origins(views);
            Ok(())
        })
        .unwrap();
        assert_eq!(seen.len(), 4);
        assert!(seen.iter().all(|origin| *origin == seen[0]));
        assert_eq!(lane.seq, 1);
    }

    #[test]
    fn an_update_over_the_largest_is_rejected_unsent_and_still_counted_as_an_attempt() {
        let (_stream, mut lane) = lane();
        let largest = Toy::LARGEST_UPDATE;
        let rejected = lane.attempt(&HEADER, &vec![0; largest + 1], |_, _| {
            panic!("an oversized update reached the publisher")
        });
        assert!(matches!(
            rejected,
            Err(PublishError::Serialization(
                WriteError::PreallocationSizeLimit { needed, limit }
            )) if (needed, limit) == (largest + 1, largest)
        ));
        assert_eq!(lane.seq, 1);
    }

    #[test]
    fn a_reader_counts_an_update_refused_for_its_length_as_one_dropped_below_its_position() {
        use crate::{
            journal::{Cause, Lost},
            ring::{Delivery, Lanes, toy::with_writer},
        };

        const TOO_LONG_AT: u32 = 7;
        let (_stream, mut lane) = lane();
        let mut cells = Vec::new();
        let too_long = vec![0; Toy::LARGEST_UPDATE + 1];
        for (version, data) in [(1, &b"kept"[..]), (TOO_LONG_AT, &too_long), (2, b"kept")] {
            let header = ToyHeader { key: 1, version };
            let _ = lane.attempt(&header, data, |_, views| {
                cells.extend(views.iter().map(|view| wincode::serialize(view).unwrap()));
                Ok(())
            });
        }

        let mut lanes = Lanes::<Toy>::default();
        let gaps = with_writer(|writer| {
            for cell in &cells {
                lanes.accept(0, Cell::decode(cell), writer);
            }
            lanes.idle();
            let mut gaps = Vec::new();
            for delivery in lanes.drain() {
                match delivery {
                    Delivery::Update { output, .. } => writer.commit(output),
                    Delivery::Gap(cause, lost) => gaps.push((cause, lost)),
                }
            }
            gaps
        });
        let dropped = Cause::Dropped { lane: 0, events: 1 };
        assert_eq!(gaps, [(dropped, Lost::AtMost(u64::from(TOO_LONG_AT)))]);
    }

    #[test]
    fn the_largest_update_occupies_exactly_the_cells_of_the_publish_batch_bound() {
        let largest = Toy::LARGEST_UPDATE;
        assert_eq!(Toy::chunks_for(largest), Toy::MAX_CHUNKS as usize);
        assert_eq!(Toy::chunks_for(largest + 1), Toy::MAX_CHUNKS as usize + 1);
        assert_eq!(Toy::chunks_for(0), 1);
    }

    #[test]
    fn lanes_draw_independent_nonces() {
        let (stream, first) = lane();
        let second = stream.try_lane().unwrap();
        assert_ne!(first.nonce, second.nonce);
    }

    #[cfg(not(miri))]
    #[test]
    fn an_event_declaring_a_payload_above_ten_mebibytes_publishes_and_assembles_one_such_update() {
        use crate::ring::{
            Delivery, Lanes,
            toy::{HUGE_TOY_MAX_PAYLOAD, HugeToy, TOY_MAX_PAYLOAD, with_writer},
        };

        const { assert!(HUGE_TOY_MAX_PAYLOAD > TOY_MAX_PAYLOAD) };
        let stream = Stream::<HugeToy>::create(&EventSystem::stub(), TOY_CONFIG).unwrap();
        let mut lane = stream.try_lane().unwrap();
        let mut cells = Vec::new();
        lane.attempt(&HEADER, &vec![7; HUGE_TOY_MAX_PAYLOAD], |_, views| {
            cells = views
                .iter()
                .map(|view| wincode::serialize(view).unwrap())
                .collect();
            Ok(())
        })
        .unwrap();
        assert_eq!(cells.len(), HugeToy::chunks_for(HUGE_TOY_MAX_PAYLOAD));
        assert!(cells.len() <= HugeToy::MAX_CHUNKS as usize);

        let mut lanes = Lanes::<HugeToy>::default();
        let assembled = with_writer(|writer| {
            for cell in &cells {
                lanes.accept(0, Cell::decode(cell), writer);
            }
            lanes.idle();
            let mut assembled = Vec::new();
            for delivery in lanes.drain() {
                let Delivery::Update { output, .. } = delivery else {
                    panic!("the update tore");
                };
                assembled.push(writer.wire(&output).len());
                writer.commit(output);
            }
            assembled
        });
        assert_eq!(assembled, [HUGE_TOY_MAX_PAYLOAD]);
    }
}
