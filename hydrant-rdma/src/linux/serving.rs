use {
    super::{
        door::{Arrival, Begin, Gone, Newcomer, Ticket},
        push::{Lane, Push},
        reaper::Closing,
        seats::Pinned,
    },
    crate::{
        Counters, Pace, Snapshot, Stop,
        landing::{Fanout, Key, Parting, Reader, Shape, Tally, Turned},
    },
    hydrant::journal::{Follower, Plain},
    std::{
        collections::HashMap,
        fmt::Display,
        io, mem,
        sync::mpsc::{Receiver, Sender, TryRecvError},
        thread,
        time::{Duration, Instant},
    },
};

const SPIN_BEFORE_PARK: Duration = Duration::from_micros(12);
const REST: Duration = Duration::from_millis(20);
const STOP_GRACE: Duration = Duration::from_secs(1);
const FINISH_GRACE: Duration = Duration::from_secs(1);
const PARTING_NAP: Duration = Duration::from_micros(100);
const PARTING_STALL: Duration = Duration::from_secs(2);

/// Whether every reader was released before the exporter returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Parted {
    Whole,
    Stuck,
}

type Forwarding<M> = Fanout<M, Follower<M>, Push>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Door {
    Open,
    Closed,
}

struct Own<M: Plain> {
    ticket: Ticket,
    reader: Reader,
    fanout: Forwarding<M>,
    turned: Turned,
    _seat: Option<Pinned>,
}

struct Shared<M: Plain> {
    fanout: Forwarding<M>,
    shape: Shape,
    generation: u64,
    turned: Turned,
}

struct Waiting<M: Plain> {
    ticket: Ticket,
    lane: Lane,
    shape: Shape,
    follower: Follower<M>,
}

pub(super) struct Serving<M: Plain> {
    arrivals: Receiver<Arrival<M>>,
    gone: Sender<Gone>,
    closing: Sender<Closing>,
    key: Key,
    stop: Stop,
    counters: Counters,
    shared: Option<Shared<M>>,
    waiting: Vec<Waiting<M>>,
    seats: HashMap<Ticket, Reader>,
    own: Vec<Own<M>>,
    retired: Tally,
    published: Snapshot,
}

impl<M: Plain> Serving<M> {
    pub(super) fn new(
        arrivals: Receiver<Arrival<M>>,
        gone: Sender<Gone>,
        closing: Sender<Closing>,
        key: Key,
        stop: Stop,
        counters: Counters,
    ) -> Self {
        Self {
            arrivals,
            gone,
            closing,
            key,
            stop,
            counters,
            shared: None,
            waiting: Vec::new(),
            seats: HashMap::new(),
            own: Vec::new(),
            retired: Tally::default(),
            published: Snapshot::default(),
        }
    }

    pub(super) fn run(mut self, pace: Pace) -> (io::Result<()>, Parted) {
        let served = self.serve(pace);
        let parted = self.part();
        (served, parted)
    }

    fn serve(&mut self, pace: Pace) -> io::Result<()> {
        let mut pacer = Pacer::new(pace);
        let mut finishing = None;
        while self.welcome() == Door::Open {
            let turned = self.turn()?;
            self.publish();
            if self.stop.stopped() || self.finished(&mut finishing) {
                break;
            }
            if turned == Turned::Moved {
                pacer.moved();
                continue;
            }
            if pacer.idle() == Rest::Park {
                self.rest();
            }
        }
        self.shut()
    }

    /// True once a finish was asked and every reader took the end of its journal, or the grace a finish gives them ran out since `since`, set at the first call after the ask.
    fn finished(&self, since: &mut Option<Instant>) -> bool {
        if !self.stop.finishing() {
            return false;
        }
        let since = *since.get_or_insert_with(Instant::now);
        self.ended() || since.elapsed() >= FINISH_GRACE
    }

    fn welcome(&mut self) -> Door {
        loop {
            match self.arrivals.try_recv() {
                Ok(arrival) => self.receive(arrival),
                Err(TryRecvError::Empty) => return Door::Open,
                Err(TryRecvError::Disconnected) => return Door::Closed,
            }
        }
    }

    fn receive(&mut self, arrival: Arrival<M>) {
        match arrival {
            Arrival::Joined(newcomer) => {
                let Newcomer {
                    ticket,
                    lane,
                    shape,
                    begin,
                } = *newcomer;
                if let Err(error) = self.seat(ticket, lane, shape, begin) {
                    self.turn_away(ticket, error);
                }
            }
            Arrival::Left(ticket) => self.leave(ticket),
        }
    }

    fn seat(
        &mut self,
        ticket: Ticket,
        lane: Lane,
        shape: Shape,
        begin: Begin<M>,
    ) -> io::Result<()> {
        match begin {
            Begin::Head(follower) if self.sharing(follower.generation()) => {
                self.share(ticket, lane, shape, follower)?;
            }
            Begin::Head(follower) => self.wait(Waiting {
                ticket,
                lane,
                shape,
                follower,
            }),
            Begin::Slot(follower, seat) => {
                let mut fanout = self.fanout(follower, shape)?;
                let reader = fanout.adopt(lane)?;
                self.own.push(Own {
                    ticket,
                    reader,
                    fanout,
                    turned: Turned::Moved,
                    _seat: seat,
                });
            }
        }
        Ok(())
    }

    /// True while the journal the readers at the head share still runs and is the one a newcomer attached to, which its generation says. Another generation means the directory holds another journal by now, whatever its shape.
    fn sharing(&self, generation: u64) -> bool {
        let running =
            |shared: &Shared<M>| !shared.fanout.finished() && shared.generation == generation;
        self.shared.as_ref().is_some_and(running)
    }

    fn share(
        &mut self,
        ticket: Ticket,
        lane: Lane,
        shape: Shape,
        follower: Follower<M>,
    ) -> io::Result<()> {
        let reader = self.shared(follower, shape)?.adopt(lane)?;
        self.seats.insert(ticket, reader);
        Ok(())
    }

    fn wait(&mut self, waiting: Waiting<M>) {
        if let Some(shared) = self.shared.as_mut() {
            shared.fanout.shut();
        }
        self.waiting.push(waiting);
    }

    fn reseat(&mut self) {
        if self.waiting.is_empty() {
            return;
        }
        if let Some(shared) = self.shared.as_mut() {
            if shared.turned == Turned::Ended {
                shared.fanout.part();
            }
            if !shared.fanout.vacant() {
                return;
            }
        }
        if let Some(over) = self.shared.take() {
            self.retired = self.retired.plus(over.fanout.tally());
            self.seats.clear();
        }
        for waiting in mem::take(&mut self.waiting) {
            let Waiting {
                ticket,
                lane,
                shape,
                follower,
            } = waiting;
            if let Err(error) = self.share(ticket, lane, shape, follower) {
                self.turn_away(ticket, error);
            }
        }
    }

    /// The fan-out the readers at the head share, which follows through `follower` when there is none yet; the follower is dropped when there is.
    fn shared(&mut self, follower: Follower<M>, shape: Shape) -> io::Result<&mut Forwarding<M>> {
        let generation = follower.generation();
        if self.shared.is_none() {
            self.shared = Some(Shared {
                fanout: self.fanout(follower, shape)?,
                shape,
                generation,
                turned: Turned::Moved,
            });
        }
        match self.shared.as_mut() {
            Some(shared) if shared.generation == generation && shared.shape == shape => {
                Ok(&mut shared.fanout)
            }
            _ => Err(io::Error::other(
                "another journal was shared since this one was",
            )),
        }
    }

    fn fanout(&self, follower: Follower<M>, shape: Shape) -> io::Result<Forwarding<M>> {
        let push = Push::new(shape.capacity(), self.closing.clone());
        Fanout::new(follower, push, shape, self.key)
    }

    fn turn_away(&self, ticket: Ticket, error: impl Display) {
        eprintln!("error: the exporter could not serve a reader: {error}");
        // reported here, so the door forgets the reader without reporting it again
        let parting = Parting::Parted;
        let _ = self.gone.send(Gone { ticket, parting });
    }

    fn leave(&mut self, ticket: Ticket) {
        self.waiting.retain(|waiting| waiting.ticket != ticket);
        if let Some(reader) = self.seats.remove(&ticket) {
            if let Some(shared) = self.shared.as_mut() {
                shared.fanout.leave(reader);
            }
            return;
        }
        if let Some(own) = self.own.iter_mut().find(|own| own.ticket == ticket) {
            own.fanout.leave(own.reader);
        }
    }

    fn turn(&mut self) -> io::Result<Turned> {
        let mut turned = Turned::Idle;
        if let Some(shared) = self.shared.as_mut() {
            shared.turned = match shared.fanout.readers() {
                0 => shared.fanout.reap().map(|()| Turned::Idle)?,
                _ => shared.fanout.turn()?,
            };
            turned = turned.or(moved(shared.turned));
        }
        for own in &mut self.own {
            own.turned = match own.fanout.readers() {
                0 => own.fanout.reap().map(|()| Turned::Idle)?,
                _ => own.fanout.turn()?,
            };
            turned = turned.or(moved(own.turned));
        }
        self.retire_vacant();
        self.reseat();
        Ok(turned)
    }

    fn retire_vacant(&mut self) {
        if let Some(over) = self.shared.take_if(|shared| shared.fanout.vacant()) {
            self.retired = self.retired.plus(over.fanout.tally());
            self.seats.clear();
        }
        let (vacant, kept): (Vec<_>, Vec<_>) =
            self.own.drain(..).partition(|own| own.fanout.vacant());
        self.own = kept;
        for own in vacant {
            self.retired = self.retired.plus(own.fanout.tally());
        }
    }

    fn rest(&mut self) {
        if !self.waiting.is_empty() {
            return thread::sleep(PARTING_NAP);
        }
        if self.in_flight() {
            return;
        }
        match self.following() {
            Some(fanout) => {
                fanout.park();
            }
            None => self.wait_for_arrival(),
        }
    }

    /// True while a fan-out waits on the wire or on its own copy, which a park would not hear for up to 20 ms: the serving thread spins on instead.
    fn in_flight(&self) -> bool {
        let shared = self.shared.iter().map(|shared| &shared.fanout);
        let mut fanouts = shared.chain(self.own.iter().map(|own| &own.fanout));
        fanouts.any(Fanout::in_flight)
    }

    /// A fan-out that still forwards its journal to a reader, to park on: the one the readers at the head share, else that of the reader that started from a slot last, whose journal is the likeliest to be the one the directory holds now.
    ///
    /// Whichever it is, the park ends when the journal moves for any of them. A turn that pulled nothing left each at the head it saw, and the park returns at once when the head has passed the one parked on: a head that moved since any of them looked has passed all that looked before, and one that looked later and found nothing stands at the same head. A journal the directory held before does not ring that bell: it is heard at the next turn, which a park puts off by 20 ms at most, as beside the readers at the head. Nor does a reader's credit, but no park starts while its read is owed.
    fn following(&mut self) -> Option<&mut Forwarding<M>> {
        let shared = self.shared.as_mut();
        let shared =
            shared.filter(|shared| shared.turned != Turned::Ended && shared.fanout.readers() > 0);
        let own = self.own.iter_mut().map(|own| &mut own.fanout);
        let mut own = own.filter(|fanout| fanout.readers() > 0 && !fanout.finished());
        match shared {
            Some(shared) => Some(&mut shared.fanout),
            None => own.next_back(),
        }
    }

    fn wait_for_arrival(&mut self) {
        if let Ok(arrival) = self.arrivals.recv_timeout(REST) {
            self.receive(arrival);
        }
    }

    fn publish(&mut self) {
        let shared = self.shared.as_ref().map(|shared| &shared.fanout);
        let fanouts = shared
            .into_iter()
            .chain(self.own.iter().map(|own| &own.fanout));
        let (readers, tally) = fanouts.fold((0, self.retired), |(readers, tally), fanout| {
            (readers + fanout.readers(), tally.plus(fanout.tally()))
        });
        let snapshot = Snapshot {
            readers: readers as u64,
            events: tally.events,
            bytes: tally.bytes,
            lapped: tally.lapped,
            dropped: tally.dropped,
            ..Snapshot::default()
        };
        if snapshot != self.published {
            self.published = snapshot;
            self.counters.publish(snapshot);
        }
    }

    fn shut(&mut self) -> io::Result<()> {
        for waiting in mem::take(&mut self.waiting) {
            self.turn_away(waiting.ticket, "the exporter stopped");
        }
        if let Some(shared) = self.shared.as_mut() {
            shared.fanout.shut();
        }
        for own in &mut self.own {
            own.fanout.shut();
        }
        let started = Instant::now();
        while !self.ended() && started.elapsed() < STOP_GRACE {
            self.turn()?;
        }
        self.publish();
        Ok(())
    }

    fn ended(&self) -> bool {
        let shared = self.shared.iter().map(|shared| shared.turned);
        let own = self.own.iter().map(|own| own.turned);
        shared.chain(own).all(|turned| turned == Turned::Ended)
    }

    fn part(&mut self) -> Parted {
        self.waiting.clear();
        for fanout in self.fanouts() {
            fanout.part();
        }
        let parted = outlast(PARTING_STALL, || {
            let fenced = self.fenced();
            if fenced > 0 {
                thread::sleep(PARTING_NAP);
            }
            fenced
        });
        self.publish();
        if parted == Parted::Stuck {
            self.abandon();
        }
        parted
    }

    fn fenced(&mut self) -> usize {
        let reaped = self.fanouts().map(|fanout| {
            let _ = fanout.reap();
            fanout.fences()
        });
        reaped.sum()
    }

    fn abandon(&mut self) {
        eprintln!(
            "error: the device did not destroy a reader's queue pair; the exporter returns and leaves its staging mapped"
        );
        if let Some(shared) = self.shared.take_if(|shared| shared.fanout.has_fences()) {
            mem::forget(shared);
        }
        let (fenced, released): (Vec<_>, Vec<_>) = mem::take(&mut self.own)
            .into_iter()
            .partition(|own| own.fanout.has_fences());
        self.own = released;
        mem::forget(fenced);
    }

    fn fanouts(&mut self) -> impl Iterator<Item = &mut Forwarding<M>> {
        let shared = self.shared.iter_mut().map(|shared| &mut shared.fanout);
        shared.chain(self.own.iter_mut().map(|own| &mut own.fanout))
    }
}

/// Waits until `fenced` counts none, or gives up once the count has not fallen for `stall`.
fn outlast(stall: Duration, mut fenced: impl FnMut() -> usize) -> Parted {
    let (mut least, mut since) = (usize::MAX, Instant::now());
    loop {
        match fenced() {
            0 => return Parted::Whole,
            left if left < least => (least, since) = (left, Instant::now()),
            _ if since.elapsed() >= stall => return Parted::Stuck,
            _ => {}
        }
    }
}

fn moved(turned: Turned) -> Turned {
    match turned {
        Turned::Moved => Turned::Moved,
        Turned::Idle | Turned::Ended => Turned::Idle,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rest {
    Spin,
    Park,
}

struct Pacer {
    pace: Pace,
    idle_since: Option<Instant>,
}

impl Pacer {
    fn new(pace: Pace) -> Self {
        Self {
            pace,
            idle_since: None,
        }
    }

    fn moved(&mut self) {
        self.idle_since = None;
    }

    fn idle(&mut self) -> Rest {
        if self.pace == Pace::Spinning {
            return Rest::Spin;
        }
        let since = *self.idle_since.get_or_insert_with(Instant::now);
        match since.elapsed() >= SPIN_BEFORE_PARK {
            true => {
                self.idle_since = None;
                Rest::Park
            }
            false => Rest::Spin,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STALL: Duration = Duration::from_millis(20);
    const SLOW: Duration = Duration::from_millis(5);
    const READERS: usize = 12;

    #[test]
    fn parting_waits_for_readers_released_one_by_one_however_long_they_take_together() {
        let mut left = READERS;
        let started = Instant::now();

        let parted = outlast(STALL, || {
            thread::sleep(SLOW);
            left -= 1;
            left
        });

        assert_eq!(parted, Parted::Whole);
        assert!(started.elapsed() > STALL);
    }

    #[test]
    fn parting_gives_up_once_no_reader_was_released_for_the_stall() {
        let started = Instant::now();

        let parted = outlast(STALL, || READERS);

        assert_eq!(parted, Parted::Stuck);
        assert!(started.elapsed() >= STALL);
    }
}
