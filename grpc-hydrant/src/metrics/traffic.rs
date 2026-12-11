use {
    crate::quota::Permit,
    std::{
        collections::{BTreeMap, HashMap},
        mem,
        ops::AddAssign,
        sync::{Arc, Mutex, MutexGuard},
    },
};

pub(crate) const LABEL_CAP: usize = 128;
pub(crate) const ROW_CAP: usize = 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Totals {
    pub(crate) messages: u64,
    pub(crate) bytes: u64,
}

impl AddAssign for Totals {
    fn add_assign(&mut self, other: Self) {
        self.messages += other.messages;
        self.bytes += other.bytes;
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Standing {
    pub(crate) streams: u64,
    pub(crate) totals: Totals,
}

#[derive(Debug, Default)]
pub(crate) struct Readout {
    pub(crate) subscribers: BTreeMap<String, Standing>,
    pub(crate) closed: Totals,
}

#[derive(Default)]
struct Books {
    open: HashMap<String, Standing>,
    closed: Totals,
}

#[derive(Clone, Default)]
pub(crate) struct Ledger(Arc<Mutex<Books>>);

pub(crate) fn capped(label: &str) -> &str {
    let end = (0..=LABEL_CAP.min(label.len()))
        .rev()
        .find(|end| label.is_char_boundary(*end))
        .unwrap_or_default();
    &label[..end]
}

impl Ledger {
    fn books(&self) -> MutexGuard<'_, Books> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn enter(&self, subscriber: &str) -> bool {
        let mut books = self.books();
        let rows = books.open.len();
        match books.open.get_mut(subscriber) {
            Some(row) => row.streams += 1,
            None if rows < ROW_CAP => {
                let row = Standing {
                    streams: 1,
                    totals: Totals::default(),
                };
                books.open.insert(subscriber.to_owned(), row);
            }
            None => return false,
        }
        true
    }

    fn fold(&self, subscriber: Option<&str>, delta: Totals) {
        let mut books = self.books();
        let Books { open, closed } = &mut *books;
        match subscriber.and_then(|key| open.get_mut(key)) {
            Some(row) => row.totals += delta,
            None => *closed += delta,
        }
    }

    fn leave(&self, subscriber: &str) {
        let mut books = self.books();
        let Books { open, closed } = &mut *books;
        let Some(row) = open.get_mut(subscriber) else {
            return;
        };
        row.streams = row.streams.saturating_sub(1);
        if row.streams == 0 {
            *closed += row.totals;
            open.remove(subscriber);
        }
    }

    pub(crate) fn read(&self) -> Readout {
        let books = self.books();
        let mut subscribers: BTreeMap<String, Standing> = BTreeMap::new();
        for (key, row) in &books.open {
            let standing = subscribers.entry(capped(key).to_owned()).or_default();
            standing.streams += row.streams;
            standing.totals += row.totals;
        }
        Readout {
            subscribers,
            closed: books.closed,
        }
    }
}

pub(crate) struct Meter {
    ledger: Ledger,
    subscription: Option<Permit<String>>,
    tracked: bool,
    pending: Totals,
}

impl Meter {
    pub(crate) fn new(ledger: Ledger, subscription: Option<Permit<String>>) -> Self {
        let tracked = subscription
            .as_ref()
            .is_some_and(|permit| ledger.enter(permit.key()));
        Self {
            ledger,
            subscription,
            tracked,
            pending: Totals::default(),
        }
    }

    fn subscriber(&self) -> Option<&str> {
        self.subscription
            .as_ref()
            .filter(|_| self.tracked)
            .map(|permit| permit.key().as_str())
    }

    pub(crate) fn message(&mut self) {
        self.pending.messages += 1;
    }

    pub(crate) fn sent(&mut self, bytes: usize) {
        self.pending.bytes += bytes as u64;
    }

    pub(crate) fn fold(&mut self) {
        if self.pending == Totals::default() {
            return;
        }
        let delta = mem::take(&mut self.pending);
        self.ledger.fold(self.subscriber(), delta);
    }
}

impl Drop for Meter {
    fn drop(&mut self) {
        self.fold();
        if let Some(subscriber) = self.subscriber() {
            self.ledger.leave(subscriber);
        }
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::quota::Quotas};

    fn metered(ledger: &Ledger, quotas: &Quotas, subscriber: &str, sent: (u64, usize)) -> Meter {
        let permit = quotas.subscription(subscriber.into()).unwrap();
        let mut meter = Meter::new(ledger.clone(), Some(permit));
        (0..sent.0).for_each(|_| meter.message());
        meter.sent(sent.1);
        meter
    }

    fn totals(messages: u64, bytes: u64) -> Totals {
        Totals { messages, bytes }
    }

    #[test]
    fn a_fold_is_visible_on_the_subscribers_row_and_survives_the_session_close() {
        let (ledger, quotas) = (Ledger::default(), Quotas::default());
        let mut meter = metered(&ledger, &quotas, "alpha", (3, 300));

        meter.fold();
        let open = ledger.read();
        assert_eq!(open.subscribers["alpha"].totals, totals(3, 300));
        assert_eq!(open.subscribers["alpha"].streams, 1);

        meter.message();
        drop(meter);
        let closed = ledger.read();
        assert!(closed.subscribers.is_empty());
        assert_eq!(closed.closed, totals(4, 300));
    }

    #[test]
    fn two_subscribers_keep_their_own_rows_and_a_second_stream_adds_to_the_first() {
        let (ledger, quotas) = (Ledger::default(), Quotas::default());
        let mut first = metered(&ledger, &quotas, "alpha", (2, 20));
        let mut second = metered(&ledger, &quotas, "alpha", (5, 50));
        let mut other = metered(&ledger, &quotas, "beta", (7, 70));
        for meter in [&mut first, &mut second, &mut other] {
            meter.fold();
        }

        let read = ledger.read();

        assert_eq!(
            read.subscribers["alpha"],
            Standing {
                streams: 2,
                totals: totals(7, 70)
            }
        );
        assert_eq!(read.subscribers["beta"].totals, totals(7, 70));
        assert_eq!(read.closed, Totals::default());
    }

    #[test]
    fn rows_leave_with_the_last_stream_and_their_totals_move_to_the_closed_aggregate_once() {
        let (ledger, quotas) = (Ledger::default(), Quotas::default());
        let mut kept = metered(&ledger, &quotas, "alpha", (1, 10));
        let left = metered(&ledger, &quotas, "beta", (4, 40));
        kept.fold();
        drop(left);

        let first = ledger.read();
        let second = ledger.read();

        assert_eq!(first.subscribers.keys().collect::<Vec<_>>(), ["alpha"]);
        assert_eq!(first.closed, totals(4, 40));
        assert_eq!(second.closed, totals(4, 40));
    }

    #[test]
    fn a_subscriber_that_is_never_read_leaves_no_row_behind_once_its_last_stream_drops() {
        let (ledger, quotas) = (Ledger::default(), Quotas::default());
        let first = metered(&ledger, &quotas, "alpha", (1, 10));
        let second = metered(&ledger, &quotas, "alpha", (2, 20));

        drop(first);
        assert_eq!(ledger.books().open["alpha"].streams, 1);
        assert_eq!(ledger.books().closed, Totals::default());
        drop(second);

        assert!(ledger.books().open.is_empty());
        assert_eq!(ledger.books().closed, totals(3, 30));
    }

    #[test]
    fn subscribers_beyond_the_row_cap_are_counted_in_the_aggregate_without_a_row() {
        let (ledger, quotas) = (Ledger::default(), Quotas::default());
        let held: Vec<Meter> = (0..ROW_CAP)
            .map(|id| metered(&ledger, &quotas, &id.to_string(), (0, 0)))
            .collect();
        let mut known = metered(&ledger, &quotas, "0", (1, 10));
        let mut beyond = metered(&ledger, &quotas, "beyond", (2, 20));
        known.fold();
        beyond.fold();

        let full = ledger.read();
        drop((beyond, known, held));

        assert_eq!(full.subscribers.len(), ROW_CAP);
        assert_eq!(full.subscribers["0"].totals, totals(1, 10));
        assert_eq!(full.subscribers["0"].streams, 2);
        assert_eq!(full.closed, totals(2, 20));
        assert!(ledger.books().open.is_empty());
        assert_eq!(ledger.read().closed, totals(3, 30));
    }

    #[test]
    fn a_stream_without_a_subscriber_counts_straight_into_the_closed_aggregate() {
        let ledger = Ledger::default();
        let mut meter = Meter::new(ledger.clone(), None);
        meter.message();
        meter.sent(9);

        drop(meter);

        assert_eq!(ledger.read().closed, totals(1, 9));
    }

    #[test]
    fn an_open_stream_with_nothing_folded_yet_still_has_a_zero_row() {
        let (ledger, quotas) = (Ledger::default(), Quotas::default());
        let _meter = metered(&ledger, &quotas, "alpha", (1, 1));

        let read = ledger.read();

        assert_eq!(read.subscribers["alpha"].totals, Totals::default());
    }

    #[test]
    fn labels_are_capped_on_a_character_boundary_and_capped_twins_share_a_row() {
        let long = "é".repeat(LABEL_CAP);
        assert_eq!(capped(&long).len(), LABEL_CAP);
        assert_eq!(capped("short"), "short");
        let (ledger, quotas) = (Ledger::default(), Quotas::default());
        let twins = ["a".repeat(LABEL_CAP) + "1", "a".repeat(LABEL_CAP) + "2"];
        let mut meters: Vec<Meter> = twins
            .iter()
            .map(|id| metered(&ledger, &quotas, id, (1, 10)))
            .collect();
        meters.iter_mut().for_each(Meter::fold);

        let read = ledger.read();

        assert_eq!(read.subscribers.len(), 1);
        assert_eq!(
            read.subscribers["a".repeat(LABEL_CAP).as_str()].totals,
            totals(2, 20)
        );
        assert_eq!(read.subscribers["a".repeat(LABEL_CAP).as_str()].streams, 2);
    }
}
