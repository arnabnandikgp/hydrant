use {
    super::support::capture,
    crate::{
        account::AccountMeta,
        capture::CaptureReader,
        capture_source::{CaptureLanes, CaptureSource},
        pipeline::{self, PipelineConfig, PipelineReport},
        suffix,
    },
    hydrant::{
        journal::{Cause, EventRef, KindRef, Lost, Read, Sealed, Writer},
        pump::{Polled, Source},
        ring::Delivery,
        shard::Reason,
    },
    std::{fs::File, io::BufReader},
};

struct ReconnectAt<S> {
    inner: S,
    chunks_before_reconnect: usize,
    chunks_seen: usize,
}

impl<S: Source> ReconnectAt<S> {
    fn new(inner: S, chunks_before_reconnect: usize) -> Self {
        Self {
            inner,
            chunks_before_reconnect,
            chunks_seen: 0,
        }
    }
}

impl<S: Source> Source for ReconnectAt<S> {
    type Meta = S::Meta;
    const LARGEST_DRAFT: usize = S::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<S::Meta>) -> Polled {
        if self.chunks_seen == self.chunks_before_reconnect {
            self.chunks_seen += 1;
            writer.gap(Cause::Reconnected, Lost::Unknown);
            return Polled::Progress;
        }
        let polled = self.inner.poll(writer);
        if polled == Polled::Progress {
            self.chunks_seen += 1;
        }
        polled
    }

    fn idle(&mut self) {
        self.inner.idle();
    }

    fn finish(&mut self, writer: &mut Writer<S::Meta>) {
        self.inner.finish(writer);
    }
}

type Identity = ([u8; 32], u64);

fn identity(event: EventRef<'_, AccountMeta>) -> Identity {
    let suffix = event.meta.suffix(event.payload.bytes());
    (event.meta.pubkey.to_bytes(), write_version(suffix))
}

fn identity_of(account: &Sealed<AccountMeta>, writer: &Writer<AccountMeta>) -> Identity {
    let suffix = account.meta().suffix(writer.wire(account));
    (account.meta().pubkey.to_bytes(), write_version(suffix))
}

fn write_version(encoded: &[u8]) -> u64 {
    suffix::decode(encoded).map_or(0, |found| found.write_version)
}

struct Assembled {
    accounts: Vec<Identity>,
    accounts_before_idle_record: (usize, usize),
}

fn assemble_directly(minimum_records: usize) -> Assembled {
    let records = CaptureReader::new(BufReader::new(File::open(capture()).unwrap())).unwrap();
    let mut lanes = CaptureLanes::default();
    let mut writer = super::support::writer();
    let mut accounts = Vec::new();
    let mut polls = 0usize;
    let mut idle_point = None;
    for (index, record) in records.enumerate() {
        let record = record.unwrap();
        let lane = record.lane as usize;
        polls += 1;
        lanes.accept(lane, record.decode(), &mut writer);
        for (extra, delivery) in lanes.drain().enumerate() {
            let Delivery::Update {
                output: account, ..
            } = delivery
            else {
                panic!("capture must assemble cleanly");
            };
            polls += usize::from(extra > 0);
            accounts.push(identity_of(&account, &writer));
            writer.commit(account);
        }
        if idle_point.is_none() && index >= minimum_records {
            idle_point = Some((polls, accounts.len()));
        }
    }
    lanes.finish(&mut writer);
    for delivery in lanes.drain() {
        let Delivery::Update {
            output: account, ..
        } = delivery
        else {
            panic!("capture must assemble cleanly");
        };
        accounts.push(identity_of(&account, &writer));
        writer.commit(account);
    }
    Assembled {
        accounts,
        accounts_before_idle_record: idle_point.expect("capture has an idle point"),
    }
}

fn run_collecting(
    source: impl Source<Meta = AccountMeta>,
    shards: usize,
) -> PipelineReport<Identity> {
    let config = PipelineConfig {
        shards,
        ..PipelineConfig::default()
    };
    pipeline::run(source, config, identity).unwrap()
}

#[test]
fn every_account_reaches_every_shard_once_in_order_with_no_overruns() {
    let expected = assemble_directly(0).accounts;
    for shards in [1, 4] {
        let report = run_collecting(CaptureSource::open(&capture()).unwrap(), shards);

        assert!(report.received.iter().all(|shard| *shard == expected));
        assert!(
            report
                .shards
                .iter()
                .all(|shard| shard.overruns == 0 && shard.gaps == 0)
        );
        assert!(
            report
                .closed
                .iter()
                .all(|close| close.reason == Reason::SourceExhausted)
        );
        assert_eq!(report.observer.pump().appended, expected.len() as u64);
    }
}

#[test]
fn a_replay_counts_every_cell_of_the_capture_in_its_statistics() {
    let records = CaptureReader::new(BufReader::new(File::open(capture()).unwrap()))
        .unwrap()
        .count();

    let report = run_collecting(CaptureSource::open(&capture()).unwrap(), 1);

    assert_eq!(report.observer.pump().cells, records as u64);
}

#[test]
fn an_injected_reconnect_is_a_gap_record_that_closes_every_subscriber() {
    let assembled = assemble_directly(1_000);
    let (records_before, accounts_before) = assembled.accounts_before_idle_record;
    let source = ReconnectAt::new(CaptureSource::open(&capture()).unwrap(), records_before);

    let report = run_collecting(source, 4);

    assert!(
        report
            .received
            .iter()
            .all(|shard| *shard == assembled.accounts[..accounts_before])
    );
    assert!(
        report
            .closed
            .iter()
            .all(|close| close.reason == Reason::Gap(Cause::Reconnected))
    );
    assert!(report.shards.iter().all(|shard| shard.gaps == 1));
    let mut port = report.audit;
    let mut cursor = port.start();
    for _ in 0..accounts_before {
        assert!(matches!(port.read(&mut cursor), Read::Record(_)));
    }
    let Read::Record(gap) = port.read(&mut cursor) else {
        panic!("expected the gap record");
    };
    assert!(
        matches!((gap.seq(), gap.kind()), (n, KindRef::Gap { cause, .. }) if n == accounts_before as u64 && cause == Cause::Reconnected)
    );
    let gap_horizon = gap.horizon();
    while let Read::Record(record) = port.read(&mut cursor) {
        assert!(record.horizon() >= gap_horizon);
    }
}
