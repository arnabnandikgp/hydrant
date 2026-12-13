//! The counters of a server and the Prometheus endpoint that exposes them.
//!
//! Every process exposes the journal series: `hydrant_events_total`, `hydrant_event_bytes_total`, `hydrant_rejected_cells`, `hydrant_retained_records`, `hydrant_retained_bytes`, `hydrant_gaps_total` by `cause`, `hydrant_version`, and the four a [`Vocabulary`] names. A gRPC server adds `hydrant_subscribers_active`, `hydrant_subscribers_joined_total`, `hydrant_lagged_closes_total`, `hydrant_stalled_resets_total`, `hydrant_open_connections`, `hydrant_dropped_connections_total`, `hydrant_authorized_total`, `hydrant_unauthorized_total`, `hydrant_closed_subscribers_messages_total`, `hydrant_closed_subscribers_bytes_total`, `hydrant_session_closes_total` by `reason`, and `hydrant_subscriber_messages_total`, `hydrant_subscriber_bytes_total` and `hydrant_subscriber_streams` by `subscriber`. A process adds series of its own as [`Extra`]s, written after these and before `hydrant_version`.

mod census;
mod extra;
mod stats;
pub(crate) mod traffic;

use {
    crate::drain::Open,
    census::close_names,
    hydrant::{journal::Cause, shutdown::ShutdownSignal},
    stats::Readings,
    std::{
        fmt::{self, Display, Write as _},
        io::{self, Read, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        sync::Arc,
        thread,
        time::{Duration, Instant},
    },
    traffic::{Readout, Standing},
};
pub use {
    census::Subscribers,
    extra::Extra,
    stats::{Discarded, Stats},
};

const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_PERIOD: Duration = Duration::from_millis(100);
const HEAD_LIMIT: usize = 4096;
const EXCHANGES: usize = 8;
const HEAD_END: &[u8] = b"\r\n\r\n";
const SCRAPE_PATH: &str = "/metrics";
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Clone, Copy)]
enum Kind {
    Counter,
    Gauge,
}

impl Display for Kind {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
        })
    }
}

/// The help texts and the metric names that differ between protocols, so that each can speak of its own events. A protocol names one as [`Protocol::VOCABULARY`](crate::protocol::Protocol::VOCABULARY).
pub struct Vocabulary {
    /// The help text of `hydrant_events_total`.
    pub events: &'static str,
    /// The help text of `hydrant_event_bytes_total`.
    pub event_bytes: &'static str,
    /// The counter of events lost to gaps.
    pub lost: Series,
    /// The gauge of the oldest position a replay is complete from, 0 before the first event.
    pub oldest: Series,
    /// The gauge of the newest position seen minus the oldest complete one, plus one.
    pub window: Series,
    /// The counter of events dropped before the journal, which a [`Discarded`] counts.
    pub discarded: Series,
    /// The label pairs of the `hydrant_version` gauge, whose value is always 1.
    pub version: fn() -> Vec<(&'static str, &'static str)>,
}

/// The name and help text of one metric.
pub struct Series {
    /// The metric name as exposed.
    pub name: &'static str,
    /// The text of its `# HELP` line.
    pub help: &'static str,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Audience {
    Grpc,
    Ring,
}

#[derive(Clone, Copy)]
enum Scope {
    Journal,
    Grpc,
}

impl Scope {
    fn reaches(self, audience: Audience) -> bool {
        matches!(
            (self, audience),
            (Self::Journal, _) | (Self::Grpc, Audience::Grpc)
        )
    }
}

struct Scalar<M> {
    name: &'static str,
    scope: Scope,
    kind: Kind,
    help: &'static str,
    read: fn(&Readings<M>) -> u64,
}

impl<M> Scalar<M> {
    fn new(
        name: &'static str,
        scope: Scope,
        kind: Kind,
        help: &'static str,
        read: fn(&Readings<M>) -> u64,
    ) -> Self {
        Self {
            name,
            scope,
            kind,
            help,
            read,
        }
    }
}

const SCALARS: usize = 19;

#[rustfmt::skip]
fn scalars<M>(words: &Vocabulary) -> [Scalar<M>; SCALARS] {
    [
        Scalar::new("hydrant_events_total", Scope::Journal, Kind::Counter, words.events, |readings| readings.pump.events),
        Scalar::new("hydrant_event_bytes_total", Scope::Journal, Kind::Counter, words.event_bytes, |readings| readings.pump.bytes),
        Scalar::new(words.lost.name, Scope::Journal, Kind::Counter, words.lost.help, |readings| readings.pump.lost),
        Scalar::new("hydrant_rejected_cells", Scope::Journal, Kind::Gauge, "Cells the publisher could not publish because the ring was full, since the current attachment", |readings| readings.pump.rejected_cells),
        Scalar::new("hydrant_retained_records", Scope::Journal, Kind::Gauge, "Records the journal holds", |readings| readings.stats.observer.retained_records()),
        Scalar::new("hydrant_retained_bytes", Scope::Journal, Kind::Gauge, "Bytes the journal holds, spare and in-flight buffers and pinned evicted segments included", |readings| readings.stats.observer.retained_bytes() as u64),
        Scalar::new(words.oldest.name, Scope::Journal, Kind::Gauge, words.oldest.help, |readings| readings.window.oldest.unwrap_or_default()),
        Scalar::new(words.window.name, Scope::Journal, Kind::Gauge, words.window.help, |readings| readings.window.positions),
        Scalar::new("hydrant_subscribers_active", Scope::Grpc, Kind::Gauge, "Subscribers with an open subscription", |readings| readings.stats.subscribers.active() as u64),
        Scalar::new("hydrant_subscribers_joined_total", Scope::Grpc, Kind::Counter, "Subscriptions opened", |readings| readings.stats.subscribers.joined_total() as u64),
        Scalar::new("hydrant_lagged_closes_total", Scope::Grpc, Kind::Counter, "Sessions closed because the journal evicted what they still needed", |readings| readings.stats.observer.lagged_closes()),
        Scalar::new("hydrant_stalled_resets_total", Scope::Grpc, Kind::Counter, "Streams reset because they stalled behind the journal's window", |readings| readings.stats.observer.evicted_closes()),
        Scalar::new("hydrant_open_connections", Scope::Grpc, Kind::Gauge, "Connections open on the shards", |readings| readings.stats.open_connections()),
        Scalar::new("hydrant_dropped_connections_total", Scope::Grpc, Kind::Counter, "Accepted connections dropped before being served", |readings| readings.stats.dropped.count()),
        Scalar::new(words.discarded.name, Scope::Journal, Kind::Counter, words.discarded.help, |readings| readings.stats.discarded.count()),
        Scalar::new("hydrant_authorized_total", Scope::Grpc, Kind::Counter, "Requests to the served methods that presented the right x-token", |readings| readings.stats.subscribers.authorized_total()),
        Scalar::new("hydrant_unauthorized_total", Scope::Grpc, Kind::Counter, "Requests to the served methods refused for a missing or wrong x-token", |readings| readings.stats.subscribers.unauthorized_total()),
        Scalar::new("hydrant_closed_subscribers_messages_total", Scope::Grpc, Kind::Counter, "Messages framed for subscribers that no longer have a stream open", |readings| readings.traffic.closed.messages),
        Scalar::new("hydrant_closed_subscribers_bytes_total", Scope::Grpc, Kind::Counter, "Bytes sent to subscribers that no longer have a stream open", |readings| readings.traffic.closed.bytes),
    ]
}

fn header(out: &mut fmt::Formatter<'_>, name: &str, kind: Kind, help: &str) -> fmt::Result {
    writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}")
}

struct Escaped<'a>(&'a str);

impl Display for Escaped<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.chars().try_for_each(|character| match character {
            '\\' => out.write_str("\\\\"),
            '"' => out.write_str("\\\""),
            '\n' => out.write_str("\\n"),
            other => out.write_char(other),
        })
    }
}

fn labelled<'n>(
    out: &mut fmt::Formatter<'_>,
    family: (&str, &str, &str, Kind),
    mut rows: impl Iterator<Item = (&'n str, u64)>,
) -> fmt::Result {
    let (name, label, help, kind) = family;
    header(out, name, kind, help)?;
    rows.try_for_each(|(value, count)| {
        writeln!(out, "{name}{{{label}=\"{}\"}} {count}", Escaped(value))
    })
}

struct Family {
    name: &'static str,
    help: &'static str,
    kind: Kind,
    read: fn(&Standing) -> u64,
}

const PER_SUBSCRIBER: [Family; 3] = [
    Family {
        name: "hydrant_subscriber_messages_total",
        help: "Messages framed for the subscriber's streams, folded in at most one ping interval late",
        kind: Kind::Counter,
        read: |standing| standing.totals.messages,
    },
    Family {
        name: "hydrant_subscriber_bytes_total",
        help: "Bytes of gRPC messages, 5-byte prefixes included, compressed as sent, handed to the subscriber's connections",
        kind: Kind::Counter,
        read: |standing| standing.totals.bytes,
    },
    Family {
        name: "hydrant_subscriber_streams",
        help: "Streams the subscriber has open",
        kind: Kind::Gauge,
        read: |standing| standing.streams,
    },
];

fn subscribers(out: &mut fmt::Formatter<'_>, traffic: &Readout) -> fmt::Result {
    for family in &PER_SUBSCRIBER {
        let rows = traffic
            .subscribers
            .iter()
            .map(|(subscriber, standing)| (subscriber.as_str(), (family.read)(standing)));
        labelled(
            out,
            (family.name, "subscriber", family.help, family.kind),
            rows,
        )?;
    }
    Ok(())
}

fn version_row(out: &mut fmt::Formatter<'_>, words: &Vocabulary) -> fmt::Result {
    header(
        out,
        "hydrant_version",
        Kind::Gauge,
        "Build information, always 1",
    )?;
    let labels = (words.version)()
        .into_iter()
        .map(|(name, value)| format!("{name}=\"{}\"", Escaped(value)))
        .collect::<Vec<_>>()
        .join(",");
    writeln!(out, "hydrant_version{{{labels}}} 1")
}

struct Exposition<'s, M>(Readings<'s, M>);

impl<M> Display for Exposition<'_, M> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let words = self.0.stats.vocabulary;
        let scalars = scalars(words);
        let reached = scalars
            .iter()
            .filter(|scalar| scalar.scope.reaches(self.0.stats.audience));
        for scalar in reached {
            header(out, scalar.name, scalar.kind, scalar.help)?;
            writeln!(out, "{} {}", scalar.name, (scalar.read)(&self.0))?;
        }
        labelled(
            out,
            (
                "hydrant_gaps_total",
                "cause",
                "Gap records appended, by cause",
                Kind::Counter,
            ),
            Cause::NAMES.into_iter().zip(self.0.pump.by_cause),
        )?;
        match self.0.stats.audience {
            Audience::Grpc => self.grpc_series(out)?,
            Audience::Ring => {}
        }
        for extra in self.0.stats.extra.iter() {
            extra.write(out)?;
        }
        version_row(out, words)
    }
}

impl<M> Exposition<'_, M> {
    fn grpc_series(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        labelled(
            out,
            (
                "hydrant_session_closes_total",
                "reason",
                "Sessions closed, by reason",
                Kind::Counter,
            ),
            close_names().zip(self.0.stats.subscribers.closes()),
        )?;
        subscribers(out, &self.0.traffic)
    }
}

enum Verdict {
    Scrape,
    NotFound,
    NotAllowed,
    Malformed,
}

impl Verdict {
    fn of(head: &[u8]) -> Self {
        let line = head.split(|byte| *byte == b'\n').next().unwrap_or_default();
        let Ok(line) = std::str::from_utf8(line) else {
            return Self::Malformed;
        };
        let mut words = line.trim_end().split(' ');
        match (words.next(), words.next()) {
            (Some(method), Some(target)) => Self::route(method, target),
            _ => Self::Malformed,
        }
    }

    fn route(method: &str, target: &str) -> Self {
        let path = target.split('?').next().unwrap_or_default();
        match (method, path) {
            (_, path) if path != SCRAPE_PATH => Self::NotFound,
            ("GET", _) => Self::Scrape,
            _ => Self::NotAllowed,
        }
    }

    fn respond<M>(&self, stats: &Stats<M>) -> String {
        match self {
            Self::Scrape => ok(&Exposition(stats.read()).to_string()),
            Self::NotFound => refusal("404 Not Found", ""),
            Self::NotAllowed => refusal("405 Method Not Allowed", "Allow: GET\r\n"),
            Self::Malformed => refusal("400 Bad Request", ""),
        }
    }
}

fn ok(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {CONTENT_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn refusal(status: &str, extra: &str) -> String {
    format!("HTTP/1.1 {status}\r\n{extra}Content-Length: 0\r\nConnection: close\r\n\r\n")
}

struct Head {
    bytes: [u8; HEAD_LIMIT],
    len: usize,
}

impl Head {
    fn read(stream: &mut TcpStream, patience: &Patience) -> io::Result<Self> {
        let mut head = Self {
            bytes: [0; HEAD_LIMIT],
            len: 0,
        };
        while !head.complete() && head.len < HEAD_LIMIT {
            stream.set_read_timeout(Some(patience.left()?))?;
            match stream.read(&mut head.bytes[head.len..]) {
                Ok(0) => break,
                Ok(read) => head.len += read,
                Err(error) if is_timeout(&error) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(head)
    }

    fn filled(&self) -> &[u8] {
        &self.bytes[..self.len]
    }

    fn complete(&self) -> bool {
        self.filled()
            .windows(HEAD_END.len())
            .any(|window| window == HEAD_END)
    }
}

struct Patience {
    deadline: Instant,
    shutdown: ShutdownSignal,
}

impl Patience {
    fn left(&self) -> io::Result<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero() && !self.shutdown.requested())
            .map(|left| left.min(POLL_PERIOD))
            .ok_or_else(|| io::ErrorKind::TimedOut.into())
    }
}

fn send(stream: &mut TcpStream, mut rest: &[u8], patience: &Patience) -> io::Result<()> {
    while !rest.is_empty() {
        stream.set_write_timeout(Some(patience.left()?))?;
        match stream.write(rest) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(sent) => rest = rest.get(sent..).unwrap_or_default(),
            Err(error) if is_timeout(&error) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn is_timeout(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    )
}

/// The Prometheus endpoint: it answers `GET /metrics` over HTTP/1.1 with the text exposition of a [`Stats`] and closes the connection.
///
/// Another path is answered 404 and another method 405. One exchange has 5 s in all, and at most 8 run at once: a connection beyond them is closed unanswered.
pub struct Scrapes<M> {
    listener: TcpListener,
    stats: Stats<M>,
    shutdown: ShutdownSignal,
}

/// The address of a [`Scrapes`] endpoint, bound before the [`Stats`] it answers with exist, so that a daemon refuses an address in use before it opens its journal.
pub struct ScrapeAddress(TcpListener);

impl ScrapeAddress {
    /// Binds `address` and prints the address bound on standard output.
    pub fn bind(address: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind(address)
            .map_err(|error| hydrant::acceptor::naming(&address, error))?;
        println!("metrics: listening on {}", listener.local_addr()?);
        listener.set_nonblocking(true)?;
        Ok(Self(listener))
    }

    /// The endpoint on this address, answering with `stats` once spawned.
    pub fn serving<M>(self, stats: Stats<M>, shutdown: ShutdownSignal) -> Scrapes<M> {
        Scrapes {
            listener: self.0,
            stats,
            shutdown,
        }
    }
}

impl<M: Send + Sync + 'static> Scrapes<M> {
    /// Binds the endpoint to `address` and prints the address bound on standard output. Nothing is answered before [`spawn`](Self::spawn).
    pub fn bind(
        address: SocketAddr,
        stats: Stats<M>,
        shutdown: ShutdownSignal,
    ) -> io::Result<Self> {
        Ok(ScrapeAddress::bind(address)?.serving(stats, shutdown))
    }

    /// Starts the thread that answers scrapes until the shutdown signal is requested, which it notices within 100 ms.
    ///
    /// ```no_run
    /// use hydrant_grpc::metrics::Scrapes;
    ///
    /// fn answer(scrapes: Scrapes<()>) -> std::io::Result<()> {
    ///     scrapes.spawn()
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// When the thread cannot be started.
    pub fn spawn(self) -> io::Result<()> {
        self.spawn_holding(None)
    }

    /// As [`spawn`](Self::spawn), with a thread that drops `open` when it ends, for the server's listeners, which wait for that before they close.
    pub(crate) fn spawn_holding(self, open: Option<Open>) -> io::Result<()> {
        thread::Builder::new()
            .name("hydrant-metrics".into())
            .spawn(move || {
                self.answer_until_stopped();
                drop(open);
            })
            .map(drop)
    }

    fn answer_until_stopped(self) {
        let slots = Arc::new(());
        while !self.shutdown.requested() {
            match self.listener.accept() {
                Ok((stream, _)) => self.hand_off(stream, &slots),
                Err(_) => thread::sleep(POLL_PERIOD),
            }
        }
    }

    // each exchange has its own thread and one deadline, so a client that sends or reads slowly delays no other scrape; a connection beyond the slots is closed unanswered
    fn hand_off(&self, stream: TcpStream, slots: &Arc<()>) {
        if Arc::strong_count(slots) > EXCHANGES {
            return;
        }
        let slot = Arc::clone(slots);
        let stats = self.stats.clone();
        let patience = Patience {
            deadline: Instant::now() + EXCHANGE_TIMEOUT,
            shutdown: self.shutdown.clone(),
        };
        let _ = thread::Builder::new()
            .name("hydrant-scrape".into())
            .spawn(move || {
                let _ = exchange(stream, &stats, &patience);
                drop(slot);
            });
    }
}

fn exchange<M>(mut stream: TcpStream, stats: &Stats<M>, patience: &Patience) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    let head = Head::read(&mut stream, patience)?;
    let response = Verdict::of(head.filled()).respond(stats);
    send(&mut stream, response.as_bytes(), patience)
}

#[cfg(test)]
mod tests {
    use {
        super::{
            census::Subscribers,
            traffic::{LABEL_CAP, Meter},
            *,
        },
        crate::{
            protocol::Protocol,
            quota::Quotas,
            testing::{Echo, free_address},
        },
        hydrant::{
            acceptor::{DroppedConnections, Load, Occupancy},
            journal::{JournalConfig, Lost, Opened, SweepStats, Writer, open},
            shard::Reason,
        },
        std::sync::atomic::{AtomicU64, Ordering::Relaxed},
    };

    struct Rig {
        stats: Stats<()>,
        quotas: Quotas,
        subscribers: Subscribers,
        address: std::net::SocketAddr,
        _writer: Writer<()>,
        _occupancy: Occupancy,
    }

    fn rig() -> Rig {
        let Opened {
            mut writer,
            observer,
            ..
        } = open::<()>(JournalConfig::default()).unwrap();
        let subscribers = Subscribers::default();
        let quotas = Quotas::default();
        let load = Load::default();
        let dropped = DroppedConnections::default();
        let stats = Stats {
            observer,
            subscribers: subscribers.clone(),
            dropped: dropped.clone(),
            discarded: Discarded::default(),
            loads: vec![load.clone()],
            audience: Audience::Grpc,
            vocabulary: Echo::VOCABULARY,
            extra: Arc::default(),
        };
        for position in 10..13 {
            writer.put(&[0; 8], (), position);
        }
        writer.gap(Cause::PublisherGone, Lost::AtMost(3));
        writer.gap(Cause::Reconnected, Lost::Unknown);
        let mut sweep = SweepStats::default();
        sweep.cells = 5;
        sweep.rejected_cells = 2;
        writer.end_sweep(sweep);
        subscribers.joined();
        subscribers.closed(Reason::Lagged);
        subscribers.left();
        let occupancy = load.occupy();
        dropped.record();
        let address = free_address();
        let shutdown = ShutdownSignal::manual().0;
        let scrapes = Scrapes::bind(address, stats.clone(), shutdown).unwrap();
        scrapes.spawn().unwrap();
        Rig {
            stats,
            quotas,
            subscribers,
            address,
            _writer: writer,
            _occupancy: occupancy,
        }
    }

    fn exchange_with(address: std::net::SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }

    fn exchange_with_open(address: std::net::SocketAddr, request: &str) -> TcpStream {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        stream
    }

    fn value_after(text: &str, key: &str) -> u64 {
        let rest = text.split(key).nth(1).unwrap();
        rest.split(['\n', ' '])
            .find(|word| !word.is_empty())
            .unwrap()
            .parse()
            .unwrap()
    }

    #[test]
    fn the_scrape_thread_lets_go_of_what_the_server_gave_it_to_hold_once_it_is_stopped() {
        let rig = rig();
        let (shutdown, stop) = ShutdownSignal::manual();
        let (listeners, open) = crate::drain::Listeners::stopped_by(stop);
        let scrapes = Scrapes::bind(free_address(), rig.stats.clone(), shutdown).unwrap();

        scrapes.spawn_holding(Some(open)).unwrap();

        listeners.close();
    }

    #[test]
    fn a_scrape_shows_every_series_with_the_value_read_from_the_journal() {
        let rig = rig();
        let response = exchange_with(rig.address, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n");
        let stats = &rig.stats;

        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
        let body = response.split("\r\n\r\n").nth(1).unwrap();
        let words = Echo::VOCABULARY;
        let pairs = [
            ("hydrant_events_total", stats.pump().events),
            (
                "hydrant_retained_records",
                stats.observer.retained_records(),
            ),
            (
                "hydrant_retained_bytes",
                stats.observer.retained_bytes() as u64,
            ),
            (words.oldest.name, stats.window().oldest.unwrap_or_default()),
            (words.window.name, stats.window().positions),
            (
                "hydrant_subscribers_active",
                stats.subscribers.active() as u64,
            ),
            (
                "hydrant_subscribers_joined_total",
                stats.subscribers.joined_total() as u64,
            ),
            (
                "hydrant_lagged_closes_total",
                stats.observer.lagged_closes(),
            ),
            (
                "hydrant_stalled_resets_total",
                stats.observer.evicted_closes(),
            ),
            (words.lost.name, stats.pump().lost),
            ("hydrant_rejected_cells", stats.pump().rejected_cells),
            ("hydrant_open_connections", stats.open_connections()),
            ("hydrant_dropped_connections_total", stats.dropped.count()),
            (words.discarded.name, stats.discarded.count()),
        ];
        for (series, value) in pairs {
            assert_eq!(
                value_after(body, &format!("\n{series} ")),
                value,
                "{series}"
            );
        }
        for (cause, count) in Cause::NAMES.iter().zip(stats.pump().by_cause) {
            let series = format!("hydrant_gaps_total{{cause=\"{cause}\"}} ");
            assert_eq!(value_after(body, &series), count, "{cause}");
        }
        assert_eq!(
            value_after(body, "hydrant_session_closes_total{reason=\"lagged\"} "),
            1
        );
        assert_eq!(
            value_after(body, "hydrant_session_closes_total{reason=\"client\"} "),
            1
        );
        assert_eq!(value_after(body, "\nhydrant_events_total "), 3);
    }

    fn body_of(rig: &Rig) -> String {
        let response = exchange_with(rig.address, "GET /metrics HTTP/1.1\r\n\r\n");
        response.split("\r\n\r\n").nth(1).unwrap().to_owned()
    }

    fn metered(rig: &Rig, subscriber: &str, sent: (u64, usize)) -> Meter {
        let permit = rig.quotas.subscription(subscriber.into()).unwrap();
        let mut meter = Meter::new(rig.subscribers.traffic().clone(), Some(permit));
        (0..sent.0).for_each(|_| meter.message());
        meter.sent(sent.1);
        meter.fold();
        meter
    }

    fn row(body: &str, series: &str) -> u64 {
        value_after(body, &format!("\n{series} "))
    }

    #[test]
    fn two_subscribers_are_scraped_with_their_own_message_and_byte_counts() {
        let rig = rig();
        let _alpha = metered(&rig, "alpha", (3, 300));
        let _beta = metered(&rig, "beta", (5, 4_000));

        let body = body_of(&rig);

        for (subscriber, messages, bytes) in [("alpha", 3, 300), ("beta", 5, 4_000)] {
            let label = format!("{{subscriber=\"{subscriber}\"}}");
            assert_eq!(
                row(&body, &format!("hydrant_subscriber_messages_total{label}")),
                messages
            );
            assert_eq!(
                row(&body, &format!("hydrant_subscriber_bytes_total{label}")),
                bytes
            );
            assert_eq!(row(&body, &format!("hydrant_subscriber_streams{label}")), 1);
        }
    }

    #[test]
    fn counters_survive_the_close_in_the_closed_aggregate_and_the_rows_leave() {
        let rig = rig();
        let alpha = metered(&rig, "alpha", (3, 300));
        let _beta = metered(&rig, "beta", (5, 4_000));
        drop(alpha);

        let body = body_of(&rig);
        let again = body_of(&rig);

        assert!(!body.contains("subscriber=\"alpha\""));
        assert!(body.contains("subscriber=\"beta\""));
        for scrape in [&body, &again] {
            assert_eq!(row(scrape, "hydrant_closed_subscribers_messages_total"), 3);
            assert_eq!(row(scrape, "hydrant_closed_subscribers_bytes_total"), 300);
        }
    }

    #[test]
    fn a_label_value_from_a_client_is_escaped_and_capped() {
        let rig = rig();
        let _hostile = metered(&rig, "a\\b\"c\nd", (1, 1));
        let _long = metered(&rig, &"x".repeat(LABEL_CAP + 50), (1, 1));

        let body = body_of(&rig);

        assert!(body.contains("hydrant_subscriber_streams{subscriber=\"a\\\\b\\\"c\\nd\"} 1\n"));
        let capped = format!("subscriber=\"{}\"", "x".repeat(LABEL_CAP));
        assert!(body.contains(&capped));
    }

    #[test]
    fn authorized_and_unauthorized_requests_and_the_version_are_scraped() {
        let rig = rig();
        (0..2).for_each(|_| rig.subscribers.authorized());
        (0..3).for_each(|_| rig.subscribers.unauthorized());

        let body = body_of(&rig);

        assert_eq!(row(&body, "hydrant_authorized_total"), 2);
        assert_eq!(row(&body, "hydrant_unauthorized_total"), 3);
        let version = body
            .lines()
            .find(|line| line.starts_with("hydrant_version{"))
            .unwrap();
        assert!(version.starts_with("hydrant_version{package=\"hydrant\",version=\""));
        assert!(version.ends_with("\"} 1"));
        assert!(version.contains(",git=\"") && version.contains(",buildts=\""));
    }

    #[test]
    fn a_client_that_sends_nothing_does_not_delay_the_next_scrape() {
        let rig = rig();
        let _silent = TcpStream::connect(rig.address).unwrap();
        let _partial = exchange_with_open(rig.address, "GET /metrics HTTP/1.1\r\n");
        let asked = Instant::now();

        let response = exchange_with(rig.address, "GET /metrics HTTP/1.1\r\n\r\n");

        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(
            asked.elapsed() < EXCHANGE_TIMEOUT / 2,
            "{:?}",
            asked.elapsed()
        );
    }

    #[test]
    fn a_connection_beyond_the_exchanges_in_flight_is_closed_unanswered() {
        let rig = rig();
        let silent: Vec<TcpStream> = (0..EXCHANGES)
            .map(|_| TcpStream::connect(rig.address).unwrap())
            .collect();

        let refused = exchange_with(rig.address, "");
        drop(silent);
        thread::sleep(POLL_PERIOD * 3);
        let answered = exchange_with(rig.address, "GET /metrics HTTP/1.1\r\n\r\n");

        assert!(refused.is_empty(), "{refused}");
        assert!(answered.starts_with("HTTP/1.1 200 OK\r\n"));
    }

    #[test]
    fn other_paths_are_not_found_and_other_methods_are_not_allowed() {
        let rig = rig();

        let missing = exchange_with(rig.address, "GET /other HTTP/1.1\r\n\r\n");
        let posted = exchange_with(rig.address, "POST /metrics HTTP/1.1\r\n\r\n");
        let query = exchange_with(rig.address, "GET /metrics?x=1 HTTP/1.1\r\n\r\n");

        assert!(missing.starts_with("HTTP/1.1 404 "));
        assert!(posted.starts_with("HTTP/1.1 405 "));
        assert!(posted.contains("Allow: GET\r\n"));
        assert!(query.starts_with("HTTP/1.1 200 "));
    }

    #[test]
    fn the_extra_series_are_scraped_as_read_after_the_servers_own_and_before_the_version() {
        let Opened { observer, .. } = open::<()>(JournalConfig::default()).unwrap();
        let readers = Arc::new(AtomicU64::new(2));
        let read = Arc::clone(&readers);
        let extra = vec![
            Extra::gauge("extra_readers", "Readers now", move || read.load(Relaxed)),
            Extra::counter("extra_events_total", "Events sent", || 7),
        ];
        let stats =
            Stats::journal_only(observer, Discarded::default(), Echo::VOCABULARY).with_extra(extra);
        let address = free_address();
        Scrapes::bind(address, stats, ShutdownSignal::manual().0)
            .unwrap()
            .spawn()
            .unwrap();

        let before = exchange_with(address, "GET /metrics HTTP/1.1\r\n\r\n");
        readers.store(5, Relaxed);
        let after = exchange_with(address, "GET /metrics HTTP/1.1\r\n\r\n");

        assert!(before.contains(
            "# HELP extra_readers Readers now\n# TYPE extra_readers gauge\nextra_readers 2\n"
        ));
        assert!(before.contains("# TYPE extra_events_total counter\nextra_events_total 7\n"));
        assert!(after.contains("\nextra_readers 5\n"));
        let at = |name: &str| before.find(name).unwrap();
        assert!(at("hydrant_gaps_total") < at("extra_readers"));
        assert!(at("extra_readers") < at("extra_events_total"));
        assert!(at("extra_events_total") < at("hydrant_version"));
    }
}
