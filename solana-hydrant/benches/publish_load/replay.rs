use {
    crate::{
        account_event::{AccountHeader, AccountPublisher},
        account_publisher::Sent,
        args::Pace,
        bench::{AccountLanes, AccountMeta, CaptureReader},
    },
    hydrant::{
        journal::{JournalConfig, Opened, open},
        ring::Delivery,
    },
    std::{
        fs::File,
        io::{self, BufReader},
        path::Path,
        thread,
        time::{Duration, Instant},
    },
};

pub fn run(publisher: &mut AccountPublisher, path: &Path, pace: Pace) -> io::Result<Sent> {
    let records = CaptureReader::new(BufReader::new(File::open(path)?))?;
    let mut lanes = AccountLanes::default();
    let Opened { mut writer, .. } =
        open::<AccountMeta>(JournalConfig::default()).map_err(io::Error::other)?;
    let mut stamp = 0;
    let mut sent = Sent::start();
    let started = Instant::now();
    let mut first_published_at = None;
    for record in records {
        let record = record?;
        let lane = record.lane as usize;
        let cell = record.decode();
        if let Ok(cell) = &cell {
            stamp = cell.header().published_at_ns;
        }
        lanes.accept(lane, cell, &mut writer);
        for delivery in lanes.drain() {
            let Delivery::Update {
                output: account, ..
            } = delivery
            else {
                continue;
            };
            let meta = *account.meta();
            let wire = writer.wire(&account);
            if let Some(header) = AccountHeader::from_wire(wire, account.position(), stamp) {
                if let Pace::Realtime = pace {
                    let first = *first_published_at.get_or_insert(header.published_at_ns);
                    let due = Duration::from_nanos(header.published_at_ns.saturating_sub(first));
                    thread::sleep(due.saturating_sub(started.elapsed()));
                }
                let data = meta.data(wire);
                sent.record(publisher.publish(&header, data), data.len());
            }
            writer.commit(account);
        }
    }
    Ok(sent)
}
