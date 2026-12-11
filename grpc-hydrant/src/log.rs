use std::{
    io::{self, Write},
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering},
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    thread,
    time::Duration,
};

const QUEUED_LINES: usize = 1024;
const FLUSH_BOUND: Duration = Duration::from_secs(1);

enum Line {
    Out(String),
    Error(String),
    Mark(SyncSender<()>),
}

struct Log {
    lines: SyncSender<Line>,
    dropped: Arc<AtomicU64>,
}

static LOG: LazyLock<Log> = LazyLock::new(|| Log::spawn(QUEUED_LINES, print));

// a shard thread only queues its line: a stopped terminal or a full pipe blocks the hydrant-log thread, never a shard
pub(crate) fn out(text: String) {
    LOG.queue(Line::Out(text));
}

pub(crate) fn error(text: String) {
    LOG.queue(Line::Error(text));
}

pub(crate) fn flush() {
    LOG.flush(FLUSH_BOUND);
}

impl Log {
    fn spawn(bound: usize, sink: impl FnMut(Line) + Send + 'static) -> Self {
        let (lines, queued) = sync_channel(bound);
        let dropped = Arc::<AtomicU64>::default();
        let counted = Arc::clone(&dropped);
        // a thread that cannot start drops the receiver, and every line is then counted as dropped
        let _ = thread::Builder::new()
            .name("hydrant-log".into())
            .spawn(move || write_queued(queued, &counted, sink));
        Self { lines, dropped }
    }

    fn queue(&self, line: Line) {
        if self.lines.try_send(line).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn flush(&self, bound: Duration) {
        let (mark, marked) = sync_channel(1);
        if self.lines.try_send(Line::Mark(mark)).is_ok() {
            let _ = marked.recv_timeout(bound);
        }
    }
}

fn write_queued(queued: Receiver<Line>, dropped: &AtomicU64, mut sink: impl FnMut(Line)) {
    for line in queued {
        match dropped.swap(0, Ordering::Relaxed) {
            0 => {}
            lines => sink(Line::Error(format!("log: dropped {lines} lines"))),
        }
        sink(line);
    }
}

fn print(line: Line) {
    let _ = match line {
        Line::Out(text) => writeln!(io::stdout().lock(), "{text}"),
        Line::Error(text) => writeln!(io::stderr().lock(), "{text}"),
        Line::Mark(mark) => mark.send(()).map_err(io::Error::other),
    };
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::sync::mpsc::{Sender, channel},
    };

    const BOUND: usize = 4;
    const EXTRA: usize = 3;
    const WAIT: Duration = Duration::from_secs(5);

    struct Rig {
        log: Log,
        entered: Receiver<()>,
        release: Sender<()>,
        written: Receiver<String>,
    }

    fn rig() -> Rig {
        let (enter, entered) = channel();
        let (release, released) = channel::<()>();
        let (write, written) = channel();
        let log = Log::spawn(BOUND, move |line| match line {
            Line::Out(text) | Line::Error(text) => {
                let _ = enter.send(());
                let _ = released.recv();
                let _ = write.send(text);
            }
            Line::Mark(mark) => drop(mark.send(())),
        });
        Rig {
            log,
            entered,
            release,
            written,
        }
    }

    #[test]
    fn a_blocked_sink_never_blocks_the_caller_and_the_lines_beyond_the_bound_are_counted() {
        let rig = rig();
        rig.log.queue(Line::Out("held".into()));
        rig.entered.recv_timeout(WAIT).unwrap();

        (0..BOUND + EXTRA).for_each(|line| rig.log.queue(Line::Out(line.to_string())));

        assert_eq!(rig.log.dropped.load(Ordering::Relaxed), EXTRA as u64);
        drop(rig.release);
        let written: Vec<String> = (0..BOUND + 2)
            .map(|_| rig.written.recv_timeout(WAIT).unwrap())
            .collect();
        assert_eq!(
            written,
            ["held", "log: dropped 3 lines", "0", "1", "2", "3"]
        );
        assert_eq!(rig.log.dropped.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_flush_returns_once_every_line_queued_before_it_is_written() {
        let rig = rig();
        drop(rig.release);
        rig.log.queue(Line::Error("first".into()));
        rig.log.queue(Line::Out("second".into()));

        rig.log.flush(WAIT);

        let written: Vec<String> = rig.written.try_iter().collect();
        assert_eq!(written, ["first", "second"]);
    }

    #[test]
    fn a_flush_gives_up_at_its_bound_when_the_sink_is_blocked() {
        let rig = rig();
        rig.log.queue(Line::Out("held".into()));
        rig.entered.recv_timeout(WAIT).unwrap();

        rig.log.flush(Duration::from_millis(50));

        assert!(rig.written.try_recv().is_err());
        drop(rig.release);
    }
}
