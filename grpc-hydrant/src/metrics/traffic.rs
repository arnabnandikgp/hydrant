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
    open: HashMap<String, Totals>,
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

    fn fold(&self, subscriber: Option<&str>, delta: Totals) {
        let mut books = self.books();
        match subscriber {
            None => books.closed += delta,
            Some(key) => match books.open.get_mut(key) {
                Some(held) => *held += delta,
                None => {
                    books.open.insert(key.to_owned(), delta);
                }
            },
        }
    }

    pub(crate) fn read(&self, streams: Vec<(String, usize)>) -> Readout {
        let mut books = self.books();
        let Books { open, closed } = &mut *books;
        let held: HashMap<&str, usize> = streams
            .iter()
            .map(|(key, count)| (key.as_str(), *count))
            .collect();
        open.retain(|key, totals| {
            let kept = held.contains_key(key.as_str());
            if !kept {
                *closed += *totals;
            }
            kept
        });
        let mut subscribers: BTreeMap<String, Standing> = BTreeMap::new();
        for (key, count) in &streams {
            let standing = subscribers.entry(capped(key).to_owned()).or_default();
            standing.streams += *count as u64;
            standing.totals += open.get(key).copied().unwrap_or_default();
        }
        Readout {
            subscribers,
            closed: *closed,
        }
    }
}

pub(crate) struct Meter {
    ledger: Ledger,
    subscription: Option<Permit<String>>,
    pending: Totals,
}

impl Meter {
    pub(crate) fn new(ledger: Ledger, subscription: Option<Permit<String>>) -> Self {
        Self {
            ledger,
            subscription,
            pending: Totals::default(),
        }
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
        let subscriber = self
            .subscription
            .as_ref()
            .map(|permit| permit.key().as_str());
        self.ledger.fold(subscriber, mem::take(&mut self.pending));
    }
}

impl Drop for Meter {
    fn drop(&mut self) {
        self.fold();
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
        let open = ledger.read(quotas.streams());
        assert_eq!(open.subscribers["alpha"].totals, totals(3, 300));
        assert_eq!(open.subscribers["alpha"].streams, 1);

        meter.message();
        drop(meter);
        let closed = ledger.read(quotas.streams());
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

        let read = ledger.read(quotas.streams());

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

        let first = ledger.read(quotas.streams());
        let second = ledger.read(quotas.streams());

        assert_eq!(first.subscribers.keys().collect::<Vec<_>>(), ["alpha"]);
        assert_eq!(first.closed, totals(4, 40));
        assert_eq!(second.closed, totals(4, 40));
    }

    #[test]
    fn a_stream_without_a_subscriber_counts_straight_into_the_closed_aggregate() {
        let ledger = Ledger::default();
        let mut meter = Meter::new(ledger.clone(), None);
        meter.message();
        meter.sent(9);

        drop(meter);

        assert_eq!(ledger.read(Vec::new()).closed, totals(1, 9));
    }

    #[test]
    fn an_open_stream_with_nothing_folded_yet_still_has_a_zero_row() {
        let (ledger, quotas) = (Ledger::default(), Quotas::default());
        let _meter = metered(&ledger, &quotas, "alpha", (1, 1));

        let read = ledger.read(quotas.streams());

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

        let read = ledger.read(quotas.streams());

        assert_eq!(read.subscribers.len(), 1);
        assert_eq!(
            read.subscribers["a".repeat(LABEL_CAP).as_str()].totals,
            totals(2, 20)
        );
        assert_eq!(read.subscribers["a".repeat(LABEL_CAP).as_str()].streams, 2);
    }
}
