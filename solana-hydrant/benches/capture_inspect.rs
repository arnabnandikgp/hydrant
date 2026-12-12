//! Prints ordering, burst and lag measurements of a capture file.
#[path = "support/mod.rs"]
mod support;

use {
    clap::Parser,
    hydrant::{
        journal::{Cause, JournalConfig, Opened, Sealed, Writer, open},
        ring::{Cell, Delivery},
    },
    solana_hydrant::{
        account_event::{AccountUpdate, CHUNK_CAPACITY},
        bench::{AccountMeta, CaptureLanes, open_reader},
    },
    std::{
        collections::HashMap,
        fmt, io,
        path::{Path, PathBuf},
        process::ExitCode,
    },
};

const NANOS_PER_MILLI: u64 = 1_000_000;

#[derive(Parser)]
struct Cli {
    capture: PathBuf,
}

fn main() -> ExitCode {
    match inspect(&support::parse::<Cli>().capture) {
        Ok(inspection) => {
            println!("{inspection}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn inspect(path: &Path) -> io::Result<Inspection> {
    let Opened { mut writer, .. } =
        open::<AccountMeta>(JournalConfig::default()).map_err(io::Error::other)?;
    let mut lanes = CaptureLanes::default();
    let mut inspection = Inspection::default();
    for record in open_reader(path)? {
        let record = record?;
        let lane = record.lane as usize;
        inspection.totals.records += 1;
        inspection.totals.chunk_bytes += record.encoded.len() as u64;
        inspection
            .bursts
            .observe(record.lane, record.received_at_ns);
        match record.decode() {
            Ok(chunk) => {
                inspection
                    .lag
                    .observe(chunk.header().published_at_ns, record.received_at_ns);
                inspection.inversions.observe_chunk(lane, &chunk);
                lanes.accept(lane, Ok(chunk), &mut writer);
            }
            Err(error) => {
                inspection.totals.undecodable += 1;
                lanes.accept(lane, Err(error), &mut writer);
            }
        }
        inspection.observe_deliveries(lanes.drain(), &mut writer);
    }
    lanes.finish(&mut writer);
    inspection.observe_deliveries(lanes.drain(), &mut writer);
    Ok(inspection)
}

#[derive(Default)]
struct Inspection {
    totals: Totals,
    inversions: Inversions,
    bursts: Bursts,
    lag: Lag,
}

impl Inspection {
    fn observe_deliveries(
        &mut self,
        deliveries: impl Iterator<Item = Delivery<Sealed<AccountMeta>>>,
        writer: &mut Writer<AccountMeta>,
    ) {
        for delivery in deliveries {
            match &delivery {
                Delivery::Update { lane, output } => self.observe_complete(*lane, output, writer),
                Delivery::Gap(Cause::Torn { .. }, _) => self.totals.assembly_errors += 1,
                Delivery::Gap(Cause::Dropped { events, .. }, _) => {
                    self.totals.dropped_accounts += events;
                }
                Delivery::Gap(Cause::MissedBeforeAttach { events, .. }, _) => {
                    self.totals.missed_accounts += events;
                }
                Delivery::Gap(Cause::Reconnected | Cause::PublisherGone | Cause::Abandoned, _) => {}
            }
            delivery.commit(writer);
        }
    }

    fn observe_complete(
        &mut self,
        lane: usize,
        account: &Sealed<AccountMeta>,
        writer: &Writer<AccountMeta>,
    ) {
        let meta = account.meta();
        let wire = writer.wire(account);
        let data_len = meta.data(wire).len();
        self.totals.accounts += 1;
        self.totals.multi_chunk_accounts += u64::from(data_len > CHUNK_CAPACITY);
        self.totals.account_data_bytes += data_len as u64;
        self.inversions.observe_account(
            lane,
            meta.pubkey.to_bytes(),
            meta.write_version(wire).unwrap_or_default(),
        );
    }
}

impl fmt::Display for Inspection {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let totals = &self.totals;
        writeln!(out, "records:               {}", totals.records)?;
        writeln!(out, "accounts:              {}", totals.accounts)?;
        writeln!(
            out,
            "multi-chunk accounts:  {}",
            totals.multi_chunk_accounts
        )?;
        writeln!(out, "chunk bytes:           {}", totals.chunk_bytes)?;
        writeln!(out, "account data bytes:    {}", totals.account_data_bytes)?;
        writeln!(out, "undecodable records:   {}", totals.undecodable)?;
        writeln!(out, "assembly errors:       {}", totals.assembly_errors)?;
        writeln!(out, "accounts dropped:      {}", totals.dropped_accounts)?;
        writeln!(out, "missed before attach:  {}", totals.missed_accounts)?;
        writeln!(
            out,
            "write_version inversions (per pubkey, arrival order): {}",
            self.inversions.total
        )?;
        writeln!(
            out,
            "  while a multi-chunk account was in flight on another lane: {}",
            self.inversions.while_other_lane_in_flight
        )?;
        let bursts = self.bursts.summary();
        writeln!(
            out,
            "cells per lane per ms (non-empty lane-ms buckets): max {}, p99.9 {}",
            bursts.max, bursts.p999
        )?;
        match self.lag.summary() {
            Some(lag) => write!(
                out,
                "reader lag per cell (received - published, ns): p50 {}, p99 {}, max {}",
                lag.p50, lag.p99, lag.max
            ),
            None => write!(
                out,
                "reader lag per cell: capture carries no publish timestamps"
            ),
        }
    }
}

#[derive(Default)]
struct Totals {
    records: u64,
    accounts: u64,
    multi_chunk_accounts: u64,
    chunk_bytes: u64,
    account_data_bytes: u64,
    undecodable: u64,
    assembly_errors: u64,
    dropped_accounts: u64,
    missed_accounts: u64,
}

#[derive(Default)]
struct Bursts {
    cells: HashMap<(u32, u64), u64>,
}

struct BurstSummary {
    max: u64,
    pub p999: u64,
}

impl Bursts {
    fn observe(&mut self, lane: u32, received_at_ns: u64) {
        *self
            .cells
            .entry((lane, received_at_ns / NANOS_PER_MILLI))
            .or_default() += 1;
    }

    fn summary(&self) -> BurstSummary {
        let mut counts: Vec<u64> = self.cells.values().copied().collect();
        counts.sort_unstable();
        BurstSummary {
            max: counts.last().copied().unwrap_or(0),
            p999: quantile(&counts, 999),
        }
    }
}

#[derive(Default)]
struct Lag {
    nanos: Vec<u64>,
}

struct LagSummary {
    pub p50: u64,
    pub p99: u64,
    max: u64,
}

impl Lag {
    fn observe(&mut self, published_at_ns: u64, received_at_ns: u64) {
        if published_at_ns != 0 {
            self.nanos
                .push(received_at_ns.saturating_sub(published_at_ns));
        }
    }

    fn summary(&self) -> Option<LagSummary> {
        let mut sorted = self.nanos.clone();
        sorted.sort_unstable();
        Some(LagSummary {
            p50: quantile(&sorted, 500),
            p99: quantile(&sorted, 990),
            max: *sorted.last()?,
        })
    }
}

#[derive(Default)]
struct Inversions {
    latest: HashMap<[u8; 32], u64>,
    multi_chunk_in_flight: Vec<bool>,
    total: u64,
    while_other_lane_in_flight: u64,
}

impl Inversions {
    fn observe_chunk(&mut self, lane: usize, chunk: &Cell<'_, AccountUpdate>) {
        if self.multi_chunk_in_flight.len() <= lane {
            self.multi_chunk_in_flight.resize(lane + 1, false);
        }
        self.multi_chunk_in_flight[lane] = chunk.index() + 1 < chunk.count();
    }

    fn observe_account(&mut self, lane: usize, pubkey: [u8; 32], write_version: u64) {
        let last = self.latest.entry(pubkey).or_insert(write_version);
        if write_version >= *last {
            *last = write_version;
            return;
        }
        self.total += 1;
        if self
            .multi_chunk_in_flight
            .iter()
            .enumerate()
            .any(|(other, in_flight)| other != lane && *in_flight)
        {
            self.while_other_lane_in_flight += 1;
        }
    }
}

fn quantile(sorted: &[u64], per_mille: usize) -> u64 {
    match sorted.len() {
        0 => 0,
        len => {
            sorted[(len * per_mille)
                .div_ceil(1000)
                .saturating_sub(1)
                .min(len - 1)]
        }
    }
}
