use {
    super::{
        Key,
        sum::{SUM_WORD, Seed},
    },
    hydrant::journal::{Cause, Ended},
};

/// The bytes of the control area ahead of a reader's ring, where the reader keeps its consumed count for the exporter to read.
pub const CONTROL_BYTES: usize = LINE;
/// The unit of a ring in bytes: every frame is a whole number of lines and starts on one.
pub const LINE: usize = 64;
pub(super) const WORD: usize = size_of::<u64>();
pub(super) const SEAL_AT: usize = 0;
pub(super) const HEADER_AT: usize = SEAL_AT + WORD;
pub(super) const BODY_AT: usize = HEADER_AT + WORD;
pub(super) const TRAILER: usize = 2 * WORD;
pub(super) const SEQ_AT: usize = BODY_AT;
pub(super) const HORIZON_AT: usize = SEQ_AT + WORD;
pub(super) const POSITION_AT: usize = HORIZON_AT + WORD;
pub(super) const META_AT: usize = POSITION_AT + WORD;
pub(super) const RESUME_AT: usize = BODY_AT;
pub(super) const ADVANCE_AT: usize = BODY_AT;
pub(super) const NEXT_SEQ_AT: usize = BODY_AT + WORD;
pub(super) const CAUSE_AT: usize = RESUME_AT + WORD;
pub(super) const LANE_AT: usize = CAUSE_AT + HALF;
pub(super) const EVENTS_AT: usize = LANE_AT + HALF;
pub(super) const FINISH_AT: usize = BODY_AT;
/// The resume word of a lapped frame whose journal named no replay floor, as the journal's own word says it.
pub(super) const NO_FLOOR: u64 = 0;
const _: () = assert!(LAPPED_BODY == JUMP_BODY && frame_bytes(JUMP_BODY) == LINE);
const _: () = assert!(TRAILER == LINE - SUM_WORD * WORD && frame_bytes(GAP_BODY) == LINE);
pub(super) const LAPPED_BODY: usize = 2 * WORD;
pub(super) const GAP_BODY: usize = EVENTS_AT + WORD - BODY_AT;
pub(super) const FINISH_BODY: usize = HALF;
pub(super) const JUMP_BODY: usize = 2 * WORD;
pub(super) const LARGEST_BODY: usize = (1 << BODY_BITS) - 1;
const HALF: usize = size_of::<u32>();
pub(super) const BODY_BITS: u32 = 56;
const KINDS: [Kind; 6] = [
    Kind::Event,
    Kind::Gap,
    Kind::Lapped,
    Kind::Ended,
    Kind::Jump,
    Kind::Skip,
];
const FINISHES: [Finish; 3] = [
    Finish::Ended(Ended::SourceExhausted),
    Finish::Ended(Ended::Shutdown),
    Finish::Gone,
];

pub(super) const fn event_body<M>(payload: usize) -> usize {
    META_AT - BODY_AT + size_of::<M>() + payload
}

pub(super) const fn frame_bytes(body: usize) -> usize {
    (BODY_AT + body + TRAILER).next_multiple_of(LINE)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Event,
    Gap,
    Lapped,
    Ended,
    Jump,
    Skip,
}

impl Kind {
    fn of(code: u32) -> Option<Self> {
        KINDS.get(code as usize).copied()
    }

    pub(super) fn fits<M>(self, body: usize) -> bool {
        match self {
            Self::Event => body >= event_body::<M>(0),
            Self::Gap => body == GAP_BODY,
            Self::Lapped => body == LAPPED_BODY,
            Self::Ended => body == FINISH_BODY,
            Self::Jump => body == JUMP_BODY,
            Self::Skip => true,
        }
    }
}

/// Writes the seal at both ends of the frame and its header; the word before the tail seal is left for the sum of the finished frame.
pub(super) fn seal(frame: &mut [u8], key: Key, seq: u64, kind: Kind, body: usize) {
    let seal = key.seal(seq).to_le_bytes();
    let tail = frame_bytes(body) - WORD;
    frame[SEAL_AT..][..WORD].copy_from_slice(&seal);
    frame[HEADER_AT..][..WORD].copy_from_slice(&Header::word(kind, body).to_le_bytes());
    frame[tail..][..WORD].copy_from_slice(&seal);
}

pub(super) fn line(key: Key, seq: u64, kind: Kind, words: [u64; 2]) -> [u8; LINE] {
    let mut line = [0; LINE];
    seal(&mut line, key, seq, kind, JUMP_BODY);
    line[BODY_AT..][..WORD].copy_from_slice(&words[0].to_le_bytes());
    line[NEXT_SEQ_AT..][..WORD].copy_from_slice(&words[1].to_le_bytes());
    let sum = Seed::of(key).sum_of(&line);
    line[LINE - TRAILER..][..WORD].copy_from_slice(&sum.to_le_bytes());
    line
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Header {
    pub(super) kind: Option<Kind>,
    pub(super) body: usize,
}

impl Header {
    pub(super) fn word(kind: Kind, body: usize) -> u64 {
        (u64::from(kind as u32) << BODY_BITS) | body as u64
    }

    pub(super) fn of(word: u64) -> Self {
        Self {
            kind: Kind::of((word >> BODY_BITS) as u32),
            body: (word & LARGEST_BODY as u64) as usize,
        }
    }

    pub(super) fn bytes(&self) -> usize {
        frame_bytes(self.body)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Finish {
    Ended(Ended),
    Gone,
}

impl Finish {
    pub(super) fn code(self) -> u32 {
        FINISHES
            .iter()
            .position(|finish| *finish == self)
            .unwrap_or_default() as u32
    }

    pub(super) fn of(code: u32) -> Option<Self> {
        FINISHES.get(code as usize).copied()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CauseWords {
    pub(super) index: u32,
    pub(super) lane: u32,
    pub(super) events: u64,
}

impl From<Cause> for CauseWords {
    fn from(cause: Cause) -> Self {
        let (lane, events) = match cause {
            Cause::Torn { lane } => (lane, 0),
            Cause::Dropped { lane, events } | Cause::MissedBeforeAttach { lane, events } => {
                (lane, events)
            }
            Cause::Reconnected | Cause::PublisherGone | Cause::Abandoned => (0, 0),
        };
        Self {
            index: cause.index() as u32,
            lane,
            events,
        }
    }
}

impl CauseWords {
    pub(super) fn cause(self) -> Option<Cause> {
        let Self {
            index,
            lane,
            events,
        } = self;
        [
            Cause::Torn { lane },
            Cause::Reconnected,
            Cause::Dropped { lane, events },
            Cause::MissedBeforeAttach { lane, events },
            Cause::PublisherGone,
            Cause::Abandoned,
        ]
        .into_iter()
        .find(|cause| cause.index() == index as usize)
    }
}
