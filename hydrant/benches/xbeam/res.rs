//! What a run costs (`run --resources`): the CPU time of the producer and of the readers over the measured window, and the memory the fan-out holds.
//!
//! CPU: the producer's thread clock, less the time it spins pacing the rate; the readers' share is the producer process's clock less the producer's thread and the sampler's, plus every reader process's clock, so the threads a library starts (bus's unparker, hydrant's ringer, iceoryx2's) count as the readers'.
//!
//! Memory: the proportional set size (`Pss` of `/proc/<pid>/smaps_rollup`) of the producer process and of every reader process, less the producer's own taken before the contender is built. Pss splits a page mapped by several processes among them, so a shared journal or segment counts once. A Unix socket's queued bytes live in the kernel and are in no Pss: they are counted apart, from `SIOCOUTQ` of the producer's sockets.

use {
    crate::child,
    std::{
        sync::{
            Mutex,
            mpsc::{self, RecvTimeoutError, Sender},
        },
        thread::{self, JoinHandle},
        time::Duration,
    },
};

/// Samples of memory taken through the measured window, the last one at the end.
const SAMPLES: u64 = 10;

fn clock_ns(clock: libc::clockid_t) -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a live timespec the call writes
    unsafe { libc::clock_gettime(clock, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

/// CPU time of the calling thread.
pub fn thread_cpu_ns() -> u64 {
    clock_ns(libc::CLOCK_THREAD_CPUTIME_ID)
}

/// The CPU clock of process `pid`: every thread of it, those that have exited too.
#[cfg(target_os = "linux")]
fn process_clock(pid: u32) -> Option<libc::clockid_t> {
    let mut clock: libc::clockid_t = 0;
    // SAFETY: `clock` is a live clockid_t the call writes
    (unsafe { libc::clock_getcpuclockid(pid as libc::pid_t, &mut clock) } == 0).then_some(clock)
}

#[cfg(not(target_os = "linux"))]
fn process_clock(_pid: u32) -> Option<libc::clockid_t> {
    None
}

/// Pss of `pid` (`self` for this process) in bytes, 0 where there is no `/proc`.
fn pss_bytes(pid: &str) -> u64 {
    let Ok(text) = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")) else {
        return 0;
    };
    text.lines()
        .find_map(|line| line.strip_prefix("Pss:"))
        .and_then(|rest| {
            rest.trim()
                .trim_end_matches("kB")
                .trim()
                .parse::<u64>()
                .ok()
        })
        .map_or(0, |kb| kb * 1024)
}

/// The producer's sockets whose queued bytes the kernel holds.
static SOCKETS: Mutex<Vec<i32>> = Mutex::new(Vec::new());

pub fn register_socket(fd: i32) {
    SOCKETS.lock().unwrap().push(fd);
}

/// Forgets the sockets before they close.
pub fn forget_sockets() {
    SOCKETS.lock().unwrap().clear();
}

/// Bytes the kernel holds for the registered sockets: what was written and is not read yet.
fn kernel_bytes() -> u64 {
    SOCKETS
        .lock()
        .unwrap()
        .iter()
        .map(|&fd| {
            let mut queued: libc::c_int = 0;
            #[cfg(target_os = "linux")]
            // SAFETY: `queued` is a live c_int the call writes
            unsafe {
                libc::ioctl(fd, libc::TIOCOUTQ, &mut queued);
            }
            #[cfg(not(target_os = "linux"))]
            let _ = fd;
            queued.max(0) as u64
        })
        .sum()
}

#[derive(Clone, Copy, Default)]
struct Memory {
    pss: u64,
    children: u64,
    kernel: u64,
}

fn memory(pids: &[u32]) -> Memory {
    let children = pids.iter().map(|pid| pss_bytes(&pid.to_string())).sum();
    Memory {
        pss: pss_bytes("self") + children,
        children,
        kernel: kernel_bytes(),
    }
}

enum Signal {
    Go { window: Duration, pids: Vec<u32> },
    Stop,
}

#[derive(Default)]
struct Peak {
    memory: Memory,
    cpu_ns: u64,
    samples: u64,
}

/// Measures one run: built before the contender, started when the measured window starts, ended when it ends.
pub struct Resources {
    baseline: u64,
    sampler: Option<(Sender<Signal>, JoinHandle<Peak>)>,
    start: Option<Start>,
}

struct Start {
    wall: u64,
    producer: u64,
    process: u64,
    children: Vec<(libc::clockid_t, u64)>,
    pids: Vec<u32>,
}

impl Resources {
    /// Starts the sampler on `cpu` and takes the baseline: the producer process before any part of the contender exists.
    pub fn new(cpu: Option<usize>) -> Self {
        let (signal, signals) = mpsc::channel::<Signal>();
        let sampler = thread::spawn(move || {
            hydrant::pin::current_thread(cpu);
            let mut peak = Peak::default();
            let Ok(Signal::Go { window, pids }) = signals.recv() else {
                return peak;
            };
            let start = std::time::Instant::now();
            for sample in 1..SAMPLES {
                let due = start + window * sample as u32 / SAMPLES as u32;
                match signals.recv_timeout(due.saturating_duration_since(std::time::Instant::now()))
                {
                    Err(RecvTimeoutError::Timeout) => {}
                    _ => break,
                }
                let cpu = thread_cpu_ns();
                let memory = memory(&pids);
                peak.cpu_ns += thread_cpu_ns() - cpu;
                peak.memory.pss = peak.memory.pss.max(memory.pss);
                peak.memory.kernel = peak.memory.kernel.max(memory.kernel);
                peak.samples += 1;
            }
            peak
        });
        Self {
            baseline: pss_bytes("self"),
            sampler: Some((signal, sampler)),
            start: None,
        }
    }

    /// The measured window starts; `window` is how long it lasts.
    pub fn start(&mut self, window: Duration) {
        let pids = child::pids();
        let children = pids
            .iter()
            .filter_map(|&pid| process_clock(pid))
            .map(|clock| (clock, clock_ns(clock)))
            .collect();
        self.start = Some(Start {
            wall: crate::common::now_ns(),
            producer: thread_cpu_ns(),
            process: clock_ns(libc::CLOCK_PROCESS_CPUTIME_ID),
            children,
            pids: pids.clone(),
        });
        if let Some((signal, _)) = &self.sampler {
            let _ = signal.send(Signal::Go { window, pids });
        }
    }

    /// The measured window ends: returns the `"cpu":{..},"mem":{..}` fields. `sent` is the messages sent in the window and `pace_ns` the time the producer spun waiting for the next one's time.
    pub fn end(&mut self, sent: u64, pace_ns: u64) -> String {
        let start = self.start.take().expect("the window started");
        let producer = thread_cpu_ns() - start.producer;
        let process = clock_ns(libc::CLOCK_PROCESS_CPUTIME_ID) - start.process;
        let children: u64 = start
            .children
            .iter()
            .map(|&(clock, at)| clock_ns(clock).saturating_sub(at))
            .sum();
        let wall = crate::common::now_ns() - start.wall;
        let (signal, sampler) = self.sampler.take().expect("one window");
        let _ = signal.send(Signal::Stop);
        let mut peak = sampler.join().unwrap();
        let last = memory(&start.pids);
        peak.memory.pss = peak.memory.pss.max(last.pss);
        peak.memory.kernel = peak.memory.kernel.max(last.kernel);
        peak.samples += 1;

        let in_process = process.saturating_sub(producer + peak.cpu_ns);
        let readers = in_process + children;
        let producer_work = producer.saturating_sub(pace_ns);
        let per_msg = |ns: u64| ns as f64 / sent.max(1) as f64;
        let cores = readers as f64 / wall.max(1) as f64;
        format!(
            "\"cpu\":{{\"producer_ns_per_msg\":{:.1},\"readers_ns_per_msg\":{:.1},\"readers_cores\":{:.4},\"producer_ns\":{},\"producer_pace_ns\":{},\"readers_ns\":{},\"in_process_ns\":{},\"children_ns\":{},\"children\":{},\"sampler_ns\":{},\"wall_ns\":{}}},\"mem\":{{\"pss_bytes\":{},\"pss_peak_bytes\":{},\"kernel_bytes\":{},\"kernel_peak_bytes\":{},\"baseline_bytes\":{},\"end_pss_total_bytes\":{},\"end_children_pss_bytes\":{},\"samples\":{}}}",
            per_msg(producer_work),
            per_msg(readers),
            cores,
            producer_work,
            pace_ns,
            readers,
            in_process,
            children,
            start.children.len(),
            peak.cpu_ns,
            wall,
            last.pss.saturating_sub(self.baseline),
            peak.memory.pss.saturating_sub(self.baseline),
            last.kernel,
            peak.memory.kernel,
            self.baseline,
            last.pss,
            last.children,
            peak.samples,
        )
    }
}
