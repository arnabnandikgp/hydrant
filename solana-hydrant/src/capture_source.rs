use {
    crate::{
        account::AccountMeta,
        account_assembly::AccountLanes,
        account_event::AccountUpdate,
        capture::{CaptureReader, CaptureRecord},
    },
    agave_event_system::wincode::ReadResult,
    hydrant::{
        journal::{Cause, Sealed, Writer},
        pump::{Polled, Source, SourceStats},
        ring::{Cell, Delivery},
    },
    std::{fs::File, io, io::BufReader, path::Path},
};

#[derive(Default)]
struct ScanOrder {
    previous: Option<usize>,
    known: usize,
}

impl ScanOrder {
    fn skipped(&mut self, lane: usize) -> impl Iterator<Item = usize> + use<> {
        self.known = self.known.max(lane + 1);
        let known = self.known;
        let between = match self.previous {
            None => 0..lane,
            Some(previous) if lane > previous => previous + 1..lane,
            Some(previous) => previous + 1..known + lane,
        };
        self.previous = Some(lane);
        between.map(move |skipped| skipped % known)
    }
}

/// The account lanes, fed from a capture. Public only for the workspace's benches.
///
/// A capture holds the cells in the order the ring was scanned, so a cell read from one lane right after a cell of another proves the lanes between them were empty then, which releases the updates held for ordering.
#[derive(Default)]
pub struct CaptureLanes {
    lanes: AccountLanes,
    order: ScanOrder,
}

impl CaptureLanes {
    /// Takes the next cell of the capture, read from `lane`. A cell that failed to decode tears the update its lane was assembling.
    pub fn accept(
        &mut self,
        lane: usize,
        cell: ReadResult<Cell<'_, AccountUpdate>>,
        writer: &mut Writer<AccountMeta>,
    ) {
        self.lanes.observe_drained(self.order.skipped(lane));
        self.lanes.accept(lane, cell, writer);
    }

    /// The next update or gap that is ready to commit to the journal, if any.
    pub fn pop(&mut self) -> Option<Delivery<Sealed<AccountMeta>>> {
        self.lanes.pop()
    }

    /// Every update and gap that is ready now, in order.
    pub fn drain(&mut self) -> impl Iterator<Item = Delivery<Sealed<AccountMeta>>> + '_ {
        self.lanes.drain()
    }

    /// Ends the capture: abandons the updates still assembling, releases those held for ordering and queues the losses not yet reported as gaps.
    pub fn finish(&mut self, writer: &mut Writer<AccountMeta>) {
        self.lanes.finish(writer);
    }

    /// As [`finish`](Self::finish), then queues one gap of `cause`. After `Cause::Reconnected` the cells that follow are taken as those of a new queue.
    pub fn close_with(&mut self, cause: Cause, writer: &mut Writer<AccountMeta>) {
        self.lanes.close_with(cause, writer);
    }

    fn flush(&mut self, writer: &mut Writer<AccountMeta>) {
        self.lanes.flush(writer, Delivery::commit);
    }

    fn cells(&self) -> u64 {
        self.lanes.cells()
    }
}

enum Replay {
    Reading(CaptureReader<BufReader<File>>),
    Finished,
}

/// Opens the capture file at `path` behind a buffer. Public only for the workspace's benches.
pub fn open_reader(path: &Path) -> io::Result<CaptureReader<BufReader<File>>> {
    CaptureReader::new(BufReader::new(File::open(path)?))
}

pub trait Stamped {
    fn next_stamp_ns(&mut self) -> Option<u64>;
}

/// A pump source that replays a capture file as fast as it is polled. Public only for the workspace's benches.
///
/// It ends at the end of the file. A record that cannot be read ends it too, after one `Torn` gap on lane 0.
pub struct CaptureSource {
    replay: Replay,
    lanes: CaptureLanes,
    next: Option<io::Result<CaptureRecord>>,
}

impl CaptureSource {
    /// Opens the capture file at `path` and reads its header.
    pub fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            replay: Replay::Reading(open_reader(path)?),
            lanes: CaptureLanes::default(),
            next: None,
        })
    }

    fn fetch(&mut self) -> Option<io::Result<CaptureRecord>> {
        match (self.next.take(), &mut self.replay) {
            (Some(record), _) => Some(record),
            (None, Replay::Reading(reader)) => reader.next(),
            (None, Replay::Finished) => None,
        }
    }

    fn read_next(&mut self, writer: &mut Writer<AccountMeta>) -> Polled {
        if matches!(self.replay, Replay::Finished) {
            return Polled::End;
        }
        let otherwise = match self.fetch() {
            None => {
                self.replay = Replay::Finished;
                self.lanes.finish(writer);
                Polled::End
            }
            Some(Err(_)) => {
                self.replay = Replay::Finished;
                self.lanes.close_with(Cause::Torn { lane: 0 }, writer);
                Polled::End
            }
            Some(Ok(record)) => {
                self.lanes
                    .accept(record.lane as usize, record.decode(), writer);
                Polled::Progress
            }
        };
        self.commit_pending(writer).unwrap_or(otherwise)
    }

    fn commit_pending(&mut self, writer: &mut Writer<AccountMeta>) -> Option<Polled> {
        self.lanes.pop()?.commit(writer);
        Some(Polled::Progress)
    }
}

impl Stamped for CaptureSource {
    fn next_stamp_ns(&mut self) -> Option<u64> {
        if self.next.is_none() {
            self.next = self.fetch();
        }
        let Some(Ok(record)) = &self.next else {
            return None;
        };
        record
            .decode()
            .ok()
            .map(|chunk| chunk.header().published_at_ns)
    }
}

impl Source for CaptureSource {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = AccountLanes::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<AccountMeta>) -> Polled {
        match self.commit_pending(writer) {
            Some(progress) => progress,
            None => self.read_next(writer),
        }
    }

    fn idle(&mut self) {}

    fn finish(&mut self, writer: &mut Writer<AccountMeta>) {
        self.lanes.flush(writer);
    }

    fn stats(&self) -> SourceStats {
        let mut stats = SourceStats::default();
        stats.cells = self.lanes.cells();
        stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn skipped(order: &mut ScanOrder, lane: usize) -> Vec<usize> {
        let mut skipped: Vec<usize> = order.skipped(lane).collect();
        skipped.sort_unstable();
        skipped
    }

    #[test]
    fn a_capture_replayed_in_real_time_or_not_names_the_largest_draft_of_an_account_update() {
        use crate::{account_event::LARGEST_ACCOUNT_DATA, serve::Realtime};

        let paced = <Realtime<CaptureSource> as Source>::LARGEST_DRAFT;

        assert_eq!(paced, <CaptureSource as Source>::LARGEST_DRAFT);
        assert_eq!(paced, AccountLanes::LARGEST_DRAFT);
        assert!(paced >= LARGEST_ACCOUNT_DATA);
    }

    #[test]
    fn a_lane_read_right_after_another_proves_the_lanes_between_them_were_empty() {
        let mut order = ScanOrder::default();
        assert_eq!(skipped(&mut order, 3), [0, 1, 2]);
        assert_eq!(skipped(&mut order, 5), [4]);
        assert_eq!(skipped(&mut order, 6), []);
    }

    #[test]
    fn a_lane_at_or_before_the_previous_one_proves_the_lanes_around_the_wrap_were_empty() {
        let mut order = ScanOrder::default();
        skipped(&mut order, 5);
        assert_eq!(skipped(&mut order, 2), [0, 1]);
        assert_eq!(skipped(&mut order, 2), [0, 1, 3, 4, 5]);
    }

    #[test]
    fn the_lane_count_is_whatever_the_capture_has_shown() {
        let mut order = ScanOrder::default();
        skipped(&mut order, 2);
        assert_eq!(skipped(&mut order, 7), [3, 4, 5, 6]);
        assert_eq!(skipped(&mut order, 1), [0]);
    }
}
