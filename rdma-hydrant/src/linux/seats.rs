use {
    super::{door::Ticket, proof::Nonce},
    crate::{control::Seating, mac},
    std::{
        net::IpAddr,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed},
        },
        time::{Duration, Instant},
    },
};

pub(super) type Token = Nonce;

/// How long a reader has to close the connection it replaced before the exporter cuts it, unless set.
pub(super) const SWITCH_WITHIN: Duration = Duration::from_secs(10);
const SETTLED_HOLDERS: usize = 2;

/// One of the readers that may start from a slot at once, counted once however many hold it and until the last of them drops it.
#[derive(Clone)]
pub(super) struct Seat(Arc<Unit>);

struct Unit(Arc<AtomicUsize>);

impl Drop for Unit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

/// The hold of a connection on the seated reader it replaces; once dropped, that reader may be replaced again.
pub(super) struct Claim(Arc<AtomicBool>);

impl Drop for Claim {
    fn drop(&mut self) {
        self.0.store(false, Relaxed);
    }
}

/// The seat as the fan-out of one connection holds it, counted as one pinned staging of `bytes` until dropped.
pub(super) struct Pinned {
    _seat: Seat,
    bytes: u64,
    pins: Arc<Pins>,
}

#[derive(Default)]
struct Pins {
    stagings: AtomicU64,
    bytes: AtomicU64,
}

impl Drop for Pinned {
    fn drop(&mut self) {
        self.pins.stagings.fetch_sub(1, Relaxed);
        self.pins.bytes.fetch_sub(self.bytes, Relaxed);
    }
}

/// The seat of a reader that starts from a slot, the token that lets it move on that seat, where it called from, and its hold on the connection it replaces.
pub(super) struct Seated {
    pub(super) seat: Seat,
    pub(super) token: Token,
    pub(super) from: IpAddr,
    pub(super) replacing: Option<Claim>,
}

/// What a token gets the caller that shows it.
pub(super) enum Replacing {
    /// The seat of the reader the token was issued to.
    Seat(Seat, Claim),
    /// That reader is not ready to be replaced: the connection it replaced itself still pins its staging. A moment later it is.
    Settling,
    /// Another replacement already holds that reader: the token was shown twice, and waiting does not help the second caller.
    Contested,
    /// No reader at the caller's address holds the token.
    Unknown,
}

struct Held {
    ticket: Ticket,
    seated: Seated,
    claimed: Arc<AtomicBool>,
    cut_at: Option<Instant>,
}

/// The seats of an exporter, and the seated readers whose connections are up.
pub(super) struct Seats {
    taken: Arc<AtomicUsize>,
    most: usize,
    switch_within: Duration,
    held: Vec<Held>,
    pins: Arc<Pins>,
    busy: u64,
    contested: u64,
}

impl Seats {
    pub(super) fn new(most: usize, switch_within: Duration) -> Self {
        Self {
            taken: Arc::default(),
            most,
            switch_within,
            held: Vec::new(),
            pins: Arc::default(),
            busy: 0,
            contested: 0,
        }
    }

    pub(super) fn take(&self) -> Option<Seat> {
        (self.taken.load(Relaxed) < self.most).then(|| {
            self.taken.fetch_add(1, Relaxed);
            Seat(Arc::new(Unit(Arc::clone(&self.taken))))
        })
    }

    /// Counts one caller refused because every seat was taken.
    pub(super) fn refuse(&mut self) {
        self.busy += 1;
    }

    /// The seat of the reader `token` was issued to, for one caller at its address at a time, and only once the staging of a connection that reader itself replaced is released, so a seat never pins more than two. A caller that finds another replacing that reader is counted and told so.
    pub(super) fn replace(&mut self, token: &Token, from: IpAddr) -> Replacing {
        let held = self
            .held
            .iter_mut()
            .find(|held| held.seated.from == from && mac::same(&held.seated.token, token));
        let Some(held) = held else {
            return Replacing::Unknown;
        };
        if held.claimed.load(Relaxed) {
            self.contested += 1;
            return Replacing::Contested;
        }
        if Arc::strong_count(&held.seated.seat.0) > SETTLED_HOLDERS {
            return Replacing::Settling;
        }
        held.claimed.store(true, Relaxed);
        held.cut_at = None;
        Replacing::Seat(held.seated.seat.clone(), Claim(Arc::clone(&held.claimed)))
    }

    /// The hold of a fan-out on `seat`, counted as one staging of `bytes` pinned.
    pub(super) fn pin(&self, seat: &Seat, bytes: usize) -> Pinned {
        let bytes = bytes as u64;
        self.pins.stagings.fetch_add(1, Relaxed);
        self.pins.bytes.fetch_add(bytes, Relaxed);
        Pinned {
            _seat: seat.clone(),
            bytes,
            pins: Arc::clone(&self.pins),
        }
    }

    /// Records a seated reader whose connection is up. The one it replaces is cut unless it closes within the time a reader is given to switch; a time too long for the clock to count is never over.
    pub(super) fn hold(&mut self, ticket: Ticket, seated: Seated, now: Instant) {
        if let Some(claim) = &seated.replacing {
            let replaced = self
                .held
                .iter_mut()
                .find(|held| Arc::ptr_eq(&held.claimed, &claim.0));
            if let Some(replaced) = replaced {
                replaced.cut_at = now.checked_add(self.switch_within);
            }
        }
        self.held.push(Held {
            ticket,
            seated,
            claimed: Arc::default(),
            cut_at: None,
        });
    }

    pub(super) fn vacate(&mut self, ticket: Ticket) {
        self.held.retain(|held| held.ticket != ticket);
    }

    /// The replaced readers that did not close in time. One whose replacement ended first is no longer replaced, and stays.
    pub(super) fn overdue(&mut self, now: Instant) -> Vec<Ticket> {
        let mut overdue = Vec::new();
        for held in &mut self.held {
            match held.cut_at {
                Some(_) if !held.claimed.load(Relaxed) => held.cut_at = None,
                Some(cut_at) if cut_at <= now => overdue.push(held.ticket),
                _ => {}
            }
        }
        overdue
    }

    /// The seats as an operator sees them.
    pub(super) fn seating(&self) -> Seating {
        let replacing = self.held.iter().filter(|held| held.claimed.load(Relaxed));
        Seating {
            seats: self.taken.load(Relaxed) as u64,
            replacing: replacing.count() as u64,
            stagings: self.pins.stagings.load(Relaxed),
            staging_bytes: self.pins.bytes.load(Relaxed),
            busy: self.busy,
            contested: self.contested,
        }
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::net::Ipv4Addr};

    const SEATS: usize = 2;
    const STAGING: usize = 1 << 20;
    const OLD: Ticket = 1;
    const NEW: Ticket = 2;
    const NEWER: Ticket = 3;
    const OLD_TOKEN: Token = [1; 32];
    const NEW_TOKEN: Token = [2; 32];
    const NEWER_TOKEN: Token = [3; 32];
    const WRONG_TOKEN: Token = [9; 32];
    const HOME: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
    const ELSEWHERE: IpAddr = IpAddr::V4(Ipv4Addr::BROADCAST);

    /// Seats with one reader settled: its connection up, and its fan-out holding the seat too.
    struct Settled {
        seats: Seats,
        fan_out: Pinned,
        now: Instant,
    }

    fn settled() -> Settled {
        let mut seats = Seats::new(SEATS, SWITCH_WITHIN);
        let now = Instant::now();
        let seat = seats.take().unwrap();
        let fan_out = seats.pin(&seat, STAGING);
        seats.hold(OLD, seated(seat, OLD_TOKEN, None), now);
        Settled {
            seats,
            fan_out,
            now,
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Said {
        Seat,
        Settling,
        Contested,
        Unknown,
    }

    fn said(replacing: Replacing) -> Said {
        match replacing {
            Replacing::Seat(..) => Said::Seat,
            Replacing::Settling => Said::Settling,
            Replacing::Contested => Said::Contested,
            Replacing::Unknown => Said::Unknown,
        }
    }

    fn granted(replacing: Replacing) -> (Seat, Claim) {
        match replacing {
            Replacing::Seat(seat, claim) => (seat, claim),
            _ => panic!("a seat for the token"),
        }
    }

    fn seated(seat: Seat, token: Token, replacing: Option<Claim>) -> Seated {
        Seated {
            seat,
            token,
            from: HOME,
            replacing,
        }
    }

    #[test]
    fn no_more_than_the_most_seats_are_taken_and_one_given_back_is_taken_again() {
        let seats = Seats::new(SEATS, SWITCH_WITHIN);
        let mut held: Vec<_> = (0..SEATS).map(|_| seats.take()).collect();

        let refused = seats.take().is_none();
        held.pop();
        let retaken = seats.take();

        assert!(held.iter().all(Option::is_some));
        assert!(refused && retaken.is_some());
        assert_eq!(seats.seating().seats, SEATS as u64);
    }

    #[test]
    fn the_seats_show_what_is_taken_being_replaced_pinned_and_refused() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();
        let staging = STAGING as u64;
        let shown = |seats, replacing, stagings, busy| Seating {
            seats,
            replacing,
            stagings,
            staging_bytes: stagings * staging,
            busy,
            contested: 0,
        };

        let settled = seats.seating();
        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        let in_flight = seats.seating();
        let _new_fan_out = seats.pin(&seat, STAGING);
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);
        seats.refuse();
        let both_up = seats.seating();
        seats.vacate(OLD);
        drop(fan_out);

        assert_eq!(settled, shown(1, 0, 1, 0));
        assert_eq!(in_flight, shown(1, 1, 1, 0));
        assert_eq!(both_up, shown(1, 1, 2, 1));
        assert_eq!(seats.seating(), shown(1, 0, 1, 1));
    }

    #[test]
    fn a_replacement_sits_on_the_seat_of_the_reader_it_replaces_and_is_never_counted() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();

        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        let in_flight = seats.seating().seats;
        seats.hold(NEW, seated(seat.clone(), NEW_TOKEN, Some(claim)), now);
        let both_up = seats.seating().seats;
        seats.vacate(OLD);
        drop(fan_out);
        let switched = seats.seating().seats;
        seats.vacate(NEW);
        drop(seat);

        assert_eq!((in_flight, both_up, switched), (1, 1, 1));
        assert_eq!(seats.seating().seats, 0);
    }

    #[test]
    fn a_wrong_stale_or_replayed_token_gets_no_seat_and_costs_the_holder_nothing() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();

        let wrong = said(seats.replace(&WRONG_TOKEN, HOME));
        let from_elsewhere = said(seats.replace(&OLD_TOKEN, ELSEWHERE));
        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        let replayed = said(seats.replace(&OLD_TOKEN, HOME));
        seats.hold(NEW, seated(seat.clone(), NEW_TOKEN, Some(claim)), now);
        let replayed_once_up = said(seats.replace(&OLD_TOKEN, HOME));
        seats.vacate(OLD);
        drop(fan_out);
        let stale = said(seats.replace(&OLD_TOKEN, HOME));
        let holder = said(seats.replace(&NEW_TOKEN, HOME));

        assert_eq!(
            (wrong, from_elsewhere, stale),
            (Said::Unknown, Said::Unknown, Said::Unknown)
        );
        assert_eq!(
            (replayed, replayed_once_up),
            (Said::Contested, Said::Contested)
        );
        assert_eq!(holder, Said::Seat);
        assert_eq!(seats.seating().seats, 1);
    }

    #[test]
    fn a_replacement_that_dies_before_or_after_it_is_up_leaves_the_reader_replaceable() {
        let Settled {
            mut seats,
            fan_out: _fan_out,
            now,
        } = settled();

        drop(granted(seats.replace(&OLD_TOKEN, HOME)));
        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);
        seats.vacate(NEW);
        let spared = seats.overdue(now + SWITCH_WITHIN);
        let again = matches!(seats.replace(&OLD_TOKEN, HOME), Replacing::Seat(..));

        assert_eq!(spared, []);
        assert!(again);
        assert_eq!(seats.seating().seats, 1);
    }

    #[test]
    fn a_cut_set_for_one_replacement_does_not_fall_on_the_reader_during_the_next() {
        let Settled {
            mut seats,
            fan_out: _fan_out,
            now,
        } = settled();
        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);
        seats.vacate(NEW);

        let _next = granted(seats.replace(&OLD_TOKEN, HOME));

        assert_eq!(seats.overdue(now + SWITCH_WITHIN), []);
    }

    #[test]
    fn the_seat_outlives_a_replaced_reader_that_dies_while_its_replacement_shakes_hands() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();

        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        seats.vacate(OLD);
        drop(fan_out);
        let orphaned = seats.seating().seats;
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);

        assert_eq!((orphaned, seats.seating().seats), (1, 1));
        assert_eq!(seats.overdue(now + SWITCH_WITHIN), []);
    }

    #[test]
    fn a_replaced_reader_that_does_not_close_is_overdue_once_a_switch_takes_no_longer() {
        let Settled {
            mut seats,
            fan_out: _fan_out,
            now,
        } = settled();
        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);

        let early = seats.overdue(now);
        let late = seats.overdue(now + SWITCH_WITHIN);

        assert_eq!((early, late), (vec![], vec![OLD]));
    }

    #[test]
    fn a_time_to_switch_too_long_for_the_clock_to_count_cuts_no_one() {
        let mut seats = Seats::new(SEATS, Duration::MAX);
        let now = Instant::now();
        let seat = seats.take().unwrap();
        let _fan_out = seats.pin(&seat, STAGING);
        seats.hold(OLD, seated(seat, OLD_TOKEN, None), now);
        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));

        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);

        assert_eq!(seats.overdue(now + SWITCH_WITHIN), []);
    }

    #[test]
    fn a_reader_is_not_replaced_again_while_what_it_replaced_still_holds_the_seat() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();
        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        seats.hold(NEW, seated(seat.clone(), NEW_TOKEN, Some(claim)), now);

        let chained = said(seats.replace(&NEW_TOKEN, HOME));
        seats.vacate(OLD);
        let fan_out_left = said(seats.replace(&NEW_TOKEN, HOME));
        drop(fan_out);
        let (newer, claim) = granted(seats.replace(&NEW_TOKEN, HOME));
        seats.hold(NEWER, seated(newer, NEWER_TOKEN, Some(claim)), now);

        assert_eq!((chained, fan_out_left), (Said::Settling, Said::Settling));
        assert_eq!(seats.seating().seats, 1);
    }

    #[test]
    fn a_token_shown_twice_is_contested_and_counted_and_one_shown_during_teardown_is_settling() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();

        let (seat, claim) = granted(seats.replace(&OLD_TOKEN, HOME));
        let in_flight = said(seats.replace(&OLD_TOKEN, HOME));
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);
        let once_up = said(seats.replace(&OLD_TOKEN, HOME));
        let tearing_down = said(seats.replace(&NEW_TOKEN, HOME));
        let counted = seats.seating();
        seats.vacate(OLD);
        drop(fan_out);
        let torn_down = said(seats.replace(&NEW_TOKEN, HOME));

        assert_eq!((in_flight, once_up), (Said::Contested, Said::Contested));
        assert_eq!((tearing_down, torn_down), (Said::Settling, Said::Seat));
        assert_eq!((counted.contested, counted.busy), (2, 0));
        assert_eq!(seats.seating().contested, 2);
    }
}
