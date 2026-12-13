use {
    super::{
        cell::{Cell, Origin},
        publishable::Assembled,
    },
    crate::journal::{DRAFT_SLACK, Draft, Writer},
    std::mem,
};

pub(super) enum Assembly<E: Assembled> {
    Idle,
    Assembling(InFlight<E>),
    Discarding(Origin),
}

pub(super) struct InFlight<E: Assembled> {
    header: E::Header,
    stamp: u64,
    expected: Expected,
    draft: Draft,
}

#[derive(Clone, Copy)]
pub(super) struct Expected {
    origin: Origin,
    next: u32,
    count: u32,
}

pub(super) enum Progress<E: Assembled> {
    Partial,
    Complete(E::Header, Draft),
}

pub(super) struct Torn;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Aborted {
    Nothing,
    InFlight,
}

impl Expected {
    fn following<E: Assembled>(head: &Cell<'_, E>) -> Option<Self> {
        (head.count() > 1).then_some(Self {
            origin: head.origin(),
            next: 1,
            count: head.count(),
        })
    }

    fn admits<E: Assembled>(&self, cell: &Cell<'_, E>) -> bool {
        cell.index() == self.next && cell.count() == self.count && cell.origin() == self.origin
    }

    fn advanced(self) -> Option<Self> {
        (self.next + 1 < self.count).then_some(Self {
            next: self.next + 1,
            ..self
        })
    }
}

impl<E: Assembled> InFlight<E> {
    fn admits(&self, cell: &Cell<'_, E>) -> bool {
        self.expected.admits(cell) && cell.stamp() == self.stamp && *cell.header() == self.header
    }
}

/// Whether a cell of an update of several holds as much data as a publisher gives the chunk at its index: every chunk before the last is full and the last is not empty.
/// An update whose chunks hold less would take a draft of the room its count claims and fill none of it.
fn is_cut_as_published<E: Assembled>(cell: &Cell<'_, E>) -> bool {
    match cell.index() + 1 < cell.count() {
        true => cell.data().len() == E::CHUNK_CAPACITY,
        false => !cell.data().is_empty(),
    }
}

impl<E: Assembled> Assembly<E> {
    pub(super) fn abort(&mut self, writer: &mut Writer<E::Meta>) -> Aborted {
        match mem::replace(self, Self::Idle) {
            Self::Idle | Self::Discarding(_) => Aborted::Nothing,
            Self::Assembling(in_flight) => {
                writer.discard(in_flight.draft);
                Aborted::InFlight
            }
        }
    }

    /// Drops the update in flight and skips the cells of it still to come, so the caller reports its loss once.
    pub(super) fn shed(&mut self, writer: &mut Writer<E::Meta>) {
        if let Self::Assembling(in_flight) = mem::replace(self, Self::Idle) {
            *self = Self::Discarding(in_flight.expected.origin);
            writer.discard(in_flight.draft);
        }
    }

    pub(super) fn begin(
        &mut self,
        head: &Cell<'_, E>,
        writer: &mut Writer<E::Meta>,
    ) -> Result<Progress<E>, Torn> {
        const {
            assert!(
                E::CHUNK_CAPACITY + E::PREFIX_BOUND + E::SUFFIX_BOUND <= DRAFT_SLACK,
                "the last cell of an update and both bounds fit the slack of a journal opened for the largest payload"
            )
        };
        *self = Self::Idle;
        if head.count() > E::MAX_CHUNKS {
            return Err(Torn);
        }
        let expected = Expected::following(head);
        let data = match expected {
            None => head.data().len(),
            Some(_) if !is_cut_as_published(head) => return self.discard(head),
            Some(_) => head.count() as usize * E::CHUNK_CAPACITY,
        };
        let Some(mut draft) = writer.try_draft(E::room(data)) else {
            return self.discard(head);
        };
        writer.write(&mut draft, head.data());
        let Some(expected) = expected else {
            return Ok(Progress::Complete(*head.header(), draft));
        };
        *self = Self::Assembling(InFlight {
            header: *head.header(),
            stamp: head.stamp(),
            expected,
            draft,
        });
        Ok(Progress::Partial)
    }

    pub(super) fn extend(
        &mut self,
        cell: &Cell<'_, E>,
        writer: &mut Writer<E::Meta>,
    ) -> Result<Progress<E>, Torn> {
        match mem::replace(self, Self::Idle) {
            Self::Discarding(origin) if origin == cell.origin() => {
                *self = Self::Discarding(origin);
                Ok(Progress::Partial)
            }
            Self::Idle | Self::Discarding(_) => self.discard(cell),
            Self::Assembling(in_flight) => self.extend_assembly(in_flight, cell, writer),
        }
    }

    fn discard(&mut self, cell: &Cell<'_, E>) -> Result<Progress<E>, Torn> {
        *self = Self::Discarding(cell.origin());
        Err(Torn)
    }

    fn extend_assembly(
        &mut self,
        mut in_flight: InFlight<E>,
        cell: &Cell<'_, E>,
        writer: &mut Writer<E::Meta>,
    ) -> Result<Progress<E>, Torn> {
        if !in_flight.admits(cell) || !is_cut_as_published(cell) {
            writer.discard(in_flight.draft);
            return self.discard(cell);
        }
        writer.write(&mut in_flight.draft, cell.data());
        match in_flight.expected.advanced() {
            Some(expected) => {
                *self = Self::Assembling(InFlight {
                    expected,
                    ..in_flight
                });
                Ok(Progress::Partial)
            }
            None => Ok(Progress::Complete(in_flight.header, in_flight.draft)),
        }
    }

    pub(super) fn in_flight(&self) -> Option<&E::Header> {
        match self {
            Self::Idle | Self::Discarding(_) => None,
            Self::Assembling(in_flight) => Some(&in_flight.header),
        }
    }
}
