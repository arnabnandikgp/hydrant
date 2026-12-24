//! Linux-only demonstration. Run through demo/run.py from a clean checkout.
#[cfg(not(target_os = "linux"))]
fn main() {
    panic!("Linux event system required")
}

#[cfg(target_os = "linux")]
fn main() {
    live::run()
}

#[cfg(target_os = "linux")]
mod live {
    use {
        hydrant::{
            journal::{self, KindRef, Read},
            pump::Pump,
            ring::{self, Publishable, Reader, RingDirs},
            shutdown::ShutdownSignal,
        },
        hydrant_solana::{
            AccountHeader, AccountMeta, AccountPublisher,
            account_event::{ACCOUNT_RING, ACCOUNT_STREAM_CONFIG, AccountUpdate, CHUNK_CAPACITY},
        },
        solana_pubkey::Pubkey,
        std::{
            env,
            fs::{self, File},
            io::{BufWriter, Write},
            sync::{
                Arc, Barrier,
                atomic::{
                    AtomicBool, AtomicU64,
                    Ordering::{Acquire, Release},
                },
            },
            thread,
            time::Duration,
        },
    };
    const BIG: usize = 1 << 20;
    const NS: u64 = 1_000_000_000;
    fn clock(id: libc::clockid_t) -> u64 {
        let mut t = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: clock_gettime writes to this local timespec.
        assert_eq!(unsafe { libc::clock_gettime(id, &mut t) }, 0);
        t.tv_sec as u64 * NS + t.tv_nsec as u64
    }
    fn now() -> u64 {
        clock(libc::CLOCK_MONOTONIC)
    }
    fn until(at: u64) {
        let t = libc::timespec {
            tv_sec: (at / NS) as _,
            tv_nsec: (at % NS) as _,
        };
        while now() < at {
            // SAFETY: an absolute deadline needs no remaining-time pointer.
            let rc = unsafe {
                libc::clock_nanosleep(
                    libc::CLOCK_MONOTONIC,
                    libc::TIMER_ABSTIME,
                    &t,
                    std::ptr::null_mut(),
                )
            };
            assert!(rc == 0 || rc == libc::EINTR);
        }
    }
    #[derive(Clone, Copy)]
    struct Job {
        phase: usize,
        lane: usize,
        ns: u64,
        size: usize,
        key: usize,
        depends: bool,
        tag: u8,
        h: AccountHeader,
    }
    struct Plan {
        case: String,
        seed: usize,
        n: usize,
        hz: usize,
        group: usize,
        warm: usize,
        secs: usize,
    }
    impl Plan {
        fn jobs(&self) -> Vec<Job> {
            let mut v = Vec::new();
            for (phase, count) in [self.n, self.hz * self.warm, self.hz * self.secs]
                .into_iter()
                .enumerate()
            {
                let mut small = 0;
                let mut prev = 0;
                for i in 0..count {
                    let id = v.len() + 1;
                    let depends = phase > 0 && self.n > 1 && i % 20 == 9;
                    let large = self.case == "mixed4" && (i + 1) % 200 == 0;
                    let (lane, size) = if phase == 0 {
                        (i, 165)
                    } else if large {
                        ((self.seed + i / 200) % self.n, BIG)
                    } else {
                        let l = (self.seed + small) % self.n;
                        small += 1;
                        (l, 165)
                    };

                    if depends {
                        assert_ne!(prev, lane);
                    }
                    prev = lane;
                    let key = if depends { id - 1 } else { id };
                    let tag = (self.seed.wrapping_mul(13) + lane * 7 + phase * 11) as u8;
                    let mut bytes = [0; 32];
                    bytes[..8].copy_from_slice(&(key as u64).to_le_bytes());
                    bytes[8..16].copy_from_slice(&(self.seed as u64).to_le_bytes());
                    let h = AccountHeader {
                        slot: 100 + phase as u64,
                        bank_id: 7 + phase as u64,
                        write_version: id as u64,
                        pubkey: Pubkey::new_from_array(bytes),
                        owner: Pubkey::default(),
                        lamports: id as u64,
                        executable: false,
                        rent_epoch: 0,
                        txn_signature: None,
                    };
                    let ns = if phase == 0 {
                        0
                    } else {
                        (i / self.group * self.group) as u64 * NS / self.hz as u64
                    };
                    v.push(Job {
                        phase,
                        lane,
                        ns,
                        size,
                        key,
                        depends,
                        tag,
                        h,
                    });
                }
            }
            v
        }
    }

    #[derive(Default, Clone, Copy)]
    struct Call {
        start: u64,
        end: u64,
        failed: bool,
    }
    #[derive(Default, Clone, Copy)]
    struct Seen {
        at: u64,
        seq: u64,
    }
    fn stamp(tag: u8, id: u64) -> u8 {
        tag.wrapping_add(id as u8)
    }
    fn payload(buf: &mut [u8], j: &Job) {
        if j.size == 0 {
            return;
        }
        let b = stamp(j.tag, j.h.lamports);
        for k in [0, j.size / 2, j.size - 1] {
            buf[k] = b;
        }
    }
    fn save_plan(jobs: &[Job]) {
        let mut w = BufWriter::new(File::create("trace").unwrap());
        for j in jobs {
            writeln!(
                w,
                "{},{},{},{},{},{},{},{},{},{}",
                j.phase,
                j.lane,
                j.h.lamports,
                j.ns,
                j.size,
                j.key,
                j.h.write_version,
                j.depends as u8,
                j.tag,
                j.h.pubkey
            )
            .unwrap();
        }
        w.flush().unwrap();
    }
    pub fn run() {
        let args: Vec<_> = env::args().collect();
        let arg = |i: usize| args[i].parse::<usize>().unwrap();
        let arm = &args[1];
        let cap = arm
            .strip_prefix("batch")
            .map(|s| s.parse::<usize>().unwrap())
            .unwrap_or(0);
        assert!(arm == "scalar" || [1, 4, 8, 16, 32].contains(&cap));
        let cfg = Plan {
            case: args[2].clone(),
            seed: arg(3),
            n: arg(4),
            hz: arg(5),
            group: arg(6),
            warm: arg(7),
            secs: arg(8),
        };
        let full = arg(9) != 0;
        assert!(matches!(cfg.case.as_str(), "mixed4" | "small4"));
        let jobs = Arc::new(cfg.jobs());
        save_plan(&jobs);
        if args.len() > 10 && args[10] == "plan" {
            return;
        }
        let constants = (
            AccountUpdate::CELL_SIZE,
            CHUNK_CAPACITY,
            AccountUpdate::chunks_for(BIG),
            AccountUpdate::chunks_for(165),
            ACCOUNT_RING.publishing_threads,
            ACCOUNT_STREAM_CONFIG.capacity,
        );
        assert_eq!(constants, (4096, 3883, 271, 1, 64, 8192));
        let n = cfg.n;

        let total = jobs.len();
        let initial = n + cfg.hz * cfg.warm;
        let mut calib: Vec<u64> = (0..1000)
            .map(|_| {
                let a = now();
                now() - a
            })
            .collect();
        calib.sort_unstable();
        let events = env::current_dir().unwrap().join("events");
        fs::create_dir(&events).unwrap();
        let mut publishers = vec![AccountPublisher::create(&events).unwrap()];
        for _ in 1..n {
            publishers.push(publishers[0].lane().unwrap());
        }
        let epochs = Arc::new([AtomicU64::new(1), AtomicU64::new(0), AtomicU64::new(0)]);
        let ready = Arc::new(Barrier::new(n + 1));
        let done = Arc::new(
            (0..total)
                .map(|_| AtomicBool::new(false))
                .collect::<Vec<_>>(),
        );
        let mut calls = vec![Call::default(); total];

        let mut workers = vec![];
        for (lane, mut publisher) in publishers.drain(..).enumerate() {
            let (jobs, ready, done, epochs) =
                (jobs.clone(), ready.clone(), done.clone(), epochs.clone());
            workers.push(thread::spawn(move || {
                let indices: Vec<_> = (0..jobs.len()).filter(|&i| jobs[i].lane == lane).collect();
                let mut log = Vec::with_capacity(indices.len());
                let max = indices.iter().map(|&i| jobs[i].size).max().unwrap();
                let mut buf = vec![0u8; max];
                let mut phase = usize::MAX;
                let mut epoch = 0;
                ready.wait();
                for i in indices {
                    let j = &jobs[i];
                    if phase != j.phase {
                        phase = j.phase;
                        buf.fill(j.tag);
                        loop {
                            epoch = epochs[phase].load(Acquire);
                            if epoch != 0 {
                                break;
                            }
                            thread::sleep(Duration::from_micros(50))
                        }
                    }
                    payload(&mut buf, j);
                    until(epoch + j.ns);
                    if j.depends {
                        while !done[i - 1].load(Acquire) {
                            thread::yield_now();
                        }
                    }
                    let start = now();
                    let sent = publisher.publish(&j.h, &buf[..j.size]);
                    let end = now();
                    done[i].store(true, Release);
                    log.push((
                        i,
                        Call {
                            start,
                            end,
                            failed: sent.is_err(),
                        },
                    ));
                    for k in [0, j.size / 2, j.size.saturating_sub(1)] {
                        if j.size != 0 {
                            buf[k] = j.tag;
                        }
                    }
                }
                (publisher, log)
            }));
        }
        if args[10] == "grpc" {
            // The daemon runs in its own process. All clients receive the same full feed.
            let clients = arg(11);
            let addr = "127.0.0.1:19873";
            let mut command = std::process::Command::new(env::var("DAEMON").unwrap());
            command
                .arg("--events-dir")
                .arg(&events)
                .args(["--grpc", addr, "--pump-spin-us", "12"]);

            if let Some(cap) = arm.strip_prefix("batch") {
                assert!(matches!(cap, "1" | "4" | "8" | "16" | "32"));
                command.args(["--pump-batch-size", cap]);
            } else {
                assert_eq!(arm, "scalar");
            }

            eprintln!("driver invoked {command:?}");
            struct Child(std::process::Child);
            impl Drop for Child {
                fn drop(&mut self) {
                    let _ = self.0.kill();
                    let _ = self.0.wait();
                }
            }
            let mut daemon = Child(command.spawn().unwrap());
            let (tx, rx) = std::sync::mpsc::channel();
            let mut consumers = Vec::new();
            for client in 0..clients {
                let tx = tx.clone();
                let jobs = jobs.clone();
                consumers.push(thread::spawn(move || {
                    use yellowstone_grpc_proto::geyser::{
                        SubscribeRequest, SubscribeRequestFilterAccounts,
                        geyser_client::GeyserClient, subscribe_update::UpdateOneof,
                    };
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(async move {
                            let mut conn = loop {
                                if let Ok(c) = GeyserClient::connect(format!("http://{addr}")).await
                                {
                                    break c.max_decoding_message_size(64 << 20);
                                }
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            };
                            let query = SubscribeRequest {
                                accounts: [(
                                    "all".to_string(),
                                    SubscribeRequestFilterAccounts::default(),
                                )]
                                .into(),
                                ..Default::default()
                            };
                            let mut updates = conn
                                .subscribe(tokio_stream::once(query))
                                .await
                                .unwrap()
                                .into_inner();
                            let mut seen = vec![0u64; total];
                            let mut last = vec![0; n];
                            tx.send((client, 0)).unwrap();
                            let mut count = 0;
                            while count < total {
                                let update =
                                    updates.message().await.unwrap().expect("premature close");
                                let at = now();
                                let Some(UpdateOneof::Account(acc)) = update.update_oneof else {
                                    continue;
                                };
                                let info = acc.account.unwrap();
                                let id = info.lamports as usize;
                                let j = &jobs[id - 1];
                                assert_eq!(j.h.write_version, info.write_version);
                                assert_eq!(j.h.pubkey.as_ref(), info.pubkey.as_slice());
                                assert_eq!(j.h.slot, acc.slot);
                                assert_eq!(Some(j.h.bank_id), acc.bank_id);
                                assert_eq!(j.size, info.data.len());
                                if j.size > 0 {
                                    assert_eq!(info.data[j.size - 1], stamp(j.tag, id as u64));
                                }
                                assert_eq!(seen[id - 1], 0);
                                assert!(id > last[j.lane]);
                                assert!(j.key == id || seen[j.key - 1] != 0);
                                last[j.lane] = id;
                                seen[id - 1] = at;
                                count += 1;
                                if count == n || count == initial {
                                    tx.send((client, count)).unwrap();
                                }
                            }
                            seen
                        })
                }));
            }
            drop(tx);
            let wait = |count| {
                let mut got = vec![false; clients];
                for _ in 0..clients {
                    let (client, reached) = rx.recv_timeout(Duration::from_secs(12)).unwrap();
                    assert_eq!(count, reached);
                    assert!(!got[client]);
                    got[client] = true;
                }
            };
            wait(0);
            thread::sleep(Duration::from_millis(100));
            ready.wait();
            wait(n);
            epochs[1].store(now() + 20_000_000, Release);
            wait(initial);
            epochs[2].store(now() + 20_000_000, Release);
            let mut keep = Vec::new();
            for worker in workers {
                let (publisher, log) = worker.join().unwrap();
                keep.push(publisher);
                for (i, c) in log {
                    calls[i] = c;
                    assert!(!c.failed);
                }
            }
            let seen: Vec<_> = consumers.into_iter().map(|c| c.join().unwrap()).collect();
            // SAFETY: signal only the live child spawned by this worker.
            assert_eq!(
                unsafe { libc::kill(daemon.0.id() as i32, libc::SIGTERM) },
                0
            );
            assert!(daemon.0.wait().unwrap().success());
            let mut w = BufWriter::new(File::create("clients.csv").unwrap());
            for i in initial..total {
                let j = &jobs[i];
                write!(
                    w,
                    "{},{},{},{},{}",
                    i + 1,
                    j.size,
                    epochs[2].load(Acquire) + j.ns,
                    calls[i].start,
                    calls[i].end
                )
                .unwrap();
                for client in &seen {
                    assert!(client[i] >= calls[i].start);
                    write!(w, ",{}", client[i]).unwrap();
                }
                writeln!(w).unwrap();
            }
            w.flush().unwrap();
            println!(
                "CLIENTS {clients} each {total} measured {} sentinels {n}",
                total - initial
            );

            return;
        }
        let source = ring::live_with(RingDirs::from(events), AccountUpdate::STREAM, move |dirs| {
            let reader = Reader::<AccountUpdate>::connect(dirs.clone())?;
            let reader = if let Some(width) = std::num::NonZeroUsize::new(cap) {
                reader.with_batch_limit(width)
            } else {
                reader
            };
            assert_eq!(reader.batch_limit().map_or(0, |c| c.get()), cap);
            println!("connected cap={cap}");
            Ok(reader)
        })
        .unwrap();
        let config = ACCOUNT_RING
            .journal_config::<AccountUpdate>()
            .with_budget(1 << 30)
            .with_ports(1);
        let journal::Opened {
            writer, mut ports, ..
        } = journal::open::<AccountMeta>(config).unwrap();
        let mut port = ports.pop().unwrap();
        let mut cursor = port.start();
        let (signal, trigger) = ShutdownSignal::manual();
        let mapping = fs::read_to_string("/proc/self/maps").unwrap();
        let memfd = mapping
            .lines()
            .filter(|l| l.contains("memfd:agave-event-stream"))
            .count();
        assert!(memfd >= 2, "missing publisher/reader mappings");
        println!(
            "constants={constants:?} memfd={memfd} clock_ns={},{} full={full}",
            calib[499], calib[989],
        );

        let mut seen = vec![Seen::default(); total];
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let pump = thread::spawn(move || {
            let mut id = 0;
            // SAFETY: current thread is live through shutdown, id is writable.
            assert_eq!(
                unsafe { libc::pthread_getcpuclockid(libc::pthread_self(), &mut id) },
                0
            );
            tx.send(id).unwrap();
            let result = Pump::new(source, writer, signal).unwrap().run();
            let end = now();
            (result, end)
        });
        let cpu_id = rx.recv().unwrap();
        ready.wait();
        let mut count = 0;
        let mut last_lane = vec![0; n];
        let (mut gaps, mut laps, mut duplicate, mut corrupt, mut order) = (0, 0, 0, 0, 0);
        let (mut epoch, mut cpu0, mut cpu1, mut finish) = (0, 0, 0, 0);
        let mut limit = now() + 10 * NS;
        let mut closing = 0;
        let mut shutdown_only = 0;
        loop {
            match port.read(&mut cursor) {
                Read::Record(r) => {
                    let at = now();
                    let KindRef::Event(e) = r.kind() else {
                        gaps += 1;
                        continue;
                    };
                    if closing != 0 {
                        shutdown_only += 1;
                    }
                    let id = e.meta.lamports as usize;
                    if id == 0 || id > total {
                        corrupt += 1;
                        continue;
                    }
                    let i = id - 1;
                    let j = &jobs[i];
                    if seen[i].at != 0 {
                        duplicate += 1;
                        continue;
                    }
                    if id <= last_lane[j.lane] || (j.depends && j.key != id && seen[i - 1].at == 0)
                    {
                        order += 1;
                    }
                    last_lane[j.lane] = id;
                    seen[i] = Seen { at, seq: r.seq() };
                    let wire = e.payload.bytes();
                    let data = e.meta.data(wire);
                    if e.meta.pubkey != j.h.pubkey
                        || e.meta.write_version(wire) != Some(j.h.write_version)
                        || e.position != j.h.slot
                        || data.len() != j.size
                        || (j.size != 0
                            && [0, j.size / 2, j.size - 1]
                                .iter()
                                .any(|&k| data[k] != stamp(j.tag, id as u64)))
                    {
                        corrupt += 1;
                    } else if full || i < n {
                        let mut expected = vec![j.tag; j.size];
                        payload(&mut expected, j);
                        if data != expected
                            || AccountHeader::from_wire(wire, e.position) != Some(j.h)
                        {
                            corrupt += 1;
                        }
                    }
                    count += 1;
                    if count == n && cfg.warm > 0 {
                        epochs[1].store(now() + 10_000_000, Release);
                        limit = now() + (cfg.warm as u64 + 8) * NS;
                    }
                    if count == initial {
                        assert!(seen[..initial].iter().all(|s| s.at != 0));
                        epoch = now() + 10_000_000;
                        epochs[2].store(epoch, Release);
                        while now() + 5_000 < epoch {
                            std::hint::spin_loop()
                        }
                        cpu0 = clock(cpu_id);
                        limit = epoch + (cfg.secs as u64 + 5) * NS;
                    }
                    if count == total {
                        finish = at;
                        cpu1 = clock(cpu_id);
                    }
                }
                Read::Idle => std::hint::spin_loop(),
                Read::Lapped { .. } => laps += 1,
                Read::Ended(_) => break,
            }
            if closing == 0 && (count == total || now() > limit) {
                closing = now();
                trigger.request();
            }
        }
        let (report, shutdown) = pump.join().unwrap();
        let mut keep = vec![];
        for handle in workers {
            let (publisher, log) = handle.join().unwrap();
            keep.push(publisher);
            for (i, c) in log {
                calls[i] = c;
            }
        }
        let mut w = BufWriter::new(File::create("events.csv").unwrap());
        writeln!(
            w,
            "id,phase,lane,size,deadline,start,end,port,sequence,failed,dep"
        )
        .unwrap();
        for (i, j) in jobs.iter().enumerate() {
            let (c, s) = (calls[i], seen[i]);
            if (j.depends && c.start < calls[i - 1].end) || (s.at != 0 && s.at < c.start) {
                order += 1;
            }
            writeln!(
                w,
                "{},{},{},{},{},{},{},{},{},{},{}",
                i + 1,
                j.phase,
                j.lane,
                j.size,
                epochs[j.phase].load(Acquire) + j.ns,
                c.start,
                c.end,
                s.at,
                s.seq,
                u8::from(c.failed),
                u8::from(j.depends)
            )
            .unwrap();
        }
        w.flush().unwrap();
        let fail = calls.iter().filter(|c| c.failed).count();
        let rss = fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find(|l| l.starts_with("VmHWM"))
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let missing = total - count;
        let cpu = cpu1.saturating_sub(cpu0);
        let shutdown_ns = shutdown.saturating_sub(closing);
        let rejected = report.rejected_cells;
        let events = report.events;
        assert_eq!(gaps, report.gaps());
        assert_eq!(count, events as usize);
        println!(
            "RESULT arm={arm} cap={cap} epoch={epoch} finish={finish} cpu={cpu} missing={missing} duplicate={duplicate} corrupt={corrupt} order_errors={order} gaps={gaps} laps={laps} rejected={rejected} failed_publishes={fail} shutdown_only={shutdown_only} shutdown_ns={shutdown_ns} rss_kib={rss} memfd={memfd} total={total}"
        );
    }
}
