use {
    super::{door::Ticket, handshake::HANDSHAKE_DEADLINE, proof::Nonce},
    crate::mac,
    std::{
        net::IpAddr,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        },
        time::{Duration, Instant},
    },
};

pub(super) type Token = Nonce;

const SWITCH_WITHIN: Duration = HANDSHAKE_DEADLINE.saturating_mul(2);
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

/// The seat of a reader that starts from a slot, the token that lets it move on that seat, where it called from, and its hold on the connection it replaces.
pub(super) struct Seated {
    pub(super) seat: Seat,
    pub(super) token: Token,
    pub(super) from: IpAddr,
    pub(super) replacing: Option<Claim>,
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
    held: Vec<Held>,
}

impl Seats {
    pub(super) fn new(most: usize) -> Self {
        Self {
            taken: Arc::default(),
            most,
            held: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn taken(&self) -> usize {
        self.taken.load(Relaxed)
    }

    pub(super) fn take(&self) -> Option<Seat> {
        (self.taken.load(Relaxed) < self.most).then(|| {
            self.taken.fetch_add(1, Relaxed);
            Seat(Arc::new(Unit(Arc::clone(&self.taken))))
        })
    }

    /// The seat of the reader `token` was issued to, for one caller at its address at a time. None while the staging of a connection that reader itself replaced is still held, so a seat never pins more than two.
    pub(super) fn replace(&mut self, token: &Token, from: IpAddr) -> Option<(Seat, Claim)> {
        let held = self
            .held
            .iter_mut()
            .find(|held| mac::same(&held.seated.token, token))?;
        let settled = Arc::strong_count(&held.seated.seat.0) <= SETTLED_HOLDERS;
        if held.seated.from != from || !settled || held.claimed.swap(true, Relaxed) {
            return None;
        }
        held.cut_at = None;
        Some((held.seated.seat.clone(), Claim(Arc::clone(&held.claimed))))
    }

    /// Records a seated reader whose connection is up. The one it replaces is cut unless it closes within the time a reader takes to switch.
    pub(super) fn hold(&mut self, ticket: Ticket, seated: Seated, now: Instant) {
        if let Some(claim) = &seated.replacing {
            let replaced = self
                .held
                .iter_mut()
                .find(|held| Arc::ptr_eq(&held.claimed, &claim.0));
            if let Some(replaced) = replaced {
                replaced.cut_at = Some(now + SWITCH_WITHIN);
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
}

#[cfg(test)]
mod tests {
    use {super::*, std::net::Ipv4Addr};

    const SEATS: usize = 2;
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
        fan_out: Seat,
        now: Instant,
    }

    fn settled() -> Settled {
        let mut seats = Seats::new(SEATS);
        let now = Instant::now();
        let fan_out = seats.take().unwrap();
        seats.hold(OLD, seated(fan_out.clone(), OLD_TOKEN, None), now);
        Settled {
            seats,
            fan_out,
            now,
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
        let seats = Seats::new(SEATS);
        let mut held: Vec<_> = (0..SEATS).map(|_| seats.take()).collect();

        let refused = seats.take().is_none();
        held.pop();
        let retaken = seats.take();

        assert!(held.iter().all(Option::is_some));
        assert!(refused && retaken.is_some());
        assert_eq!(seats.taken(), SEATS);
    }

    #[test]
    fn a_replacement_sits_on_the_seat_of_the_reader_it_replaces_and_is_never_counted() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();

        let (seat, claim) = seats.replace(&OLD_TOKEN, HOME).unwrap();
        let in_flight = seats.taken();
        seats.hold(NEW, seated(seat.clone(), NEW_TOKEN, Some(claim)), now);
        let both_up = seats.taken();
        seats.vacate(OLD);
        drop(fan_out);
        let switched = seats.taken();
        seats.vacate(NEW);
        drop(seat);

        assert_eq!((in_flight, both_up, switched), (1, 1, 1));
        assert_eq!(seats.taken(), 0);
    }

    #[test]
    fn a_wrong_stale_or_replayed_token_gets_no_seat_and_costs_the_holder_nothing() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();

        let wrong = seats.replace(&WRONG_TOKEN, HOME).is_none();
        let from_elsewhere = seats.replace(&OLD_TOKEN, ELSEWHERE).is_none();
        let (seat, claim) = seats.replace(&OLD_TOKEN, HOME).unwrap();
        let replayed = seats.replace(&OLD_TOKEN, HOME).is_none();
        seats.hold(NEW, seated(seat.clone(), NEW_TOKEN, Some(claim)), now);
        let replayed_once_up = seats.replace(&OLD_TOKEN, HOME).is_none();
        seats.vacate(OLD);
        drop(fan_out);
        let stale = seats.replace(&OLD_TOKEN, HOME).is_none();
        let holder = seats.replace(&NEW_TOKEN, HOME).is_some();

        assert!(wrong && from_elsewhere && replayed && replayed_once_up && stale);
        assert!(holder);
        assert_eq!(seats.taken(), 1);
    }

    #[test]
    fn a_replacement_that_dies_before_or_after_it_is_up_leaves_the_reader_replaceable() {
        let Settled {
            mut seats,
            fan_out: _fan_out,
            now,
        } = settled();

        drop(seats.replace(&OLD_TOKEN, HOME).unwrap());
        let (seat, claim) = seats.replace(&OLD_TOKEN, HOME).unwrap();
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);
        seats.vacate(NEW);
        let spared = seats.overdue(now + SWITCH_WITHIN);
        let again = seats.replace(&OLD_TOKEN, HOME).is_some();

        assert_eq!(spared, []);
        assert!(again);
        assert_eq!(seats.taken(), 1);
    }

    #[test]
    fn a_cut_set_for_one_replacement_does_not_fall_on_the_reader_during_the_next() {
        let Settled {
            mut seats,
            fan_out: _fan_out,
            now,
        } = settled();
        let (seat, claim) = seats.replace(&OLD_TOKEN, HOME).unwrap();
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);
        seats.vacate(NEW);

        let _next = seats.replace(&OLD_TOKEN, HOME).unwrap();

        assert_eq!(seats.overdue(now + SWITCH_WITHIN), []);
    }

    #[test]
    fn the_seat_outlives_a_replaced_reader_that_dies_while_its_replacement_shakes_hands() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();

        let (seat, claim) = seats.replace(&OLD_TOKEN, HOME).unwrap();
        seats.vacate(OLD);
        drop(fan_out);
        let orphaned = seats.taken();
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);

        assert_eq!((orphaned, seats.taken()), (1, 1));
        assert_eq!(seats.overdue(now + SWITCH_WITHIN), []);
    }

    #[test]
    fn a_replaced_reader_that_does_not_close_is_overdue_once_a_switch_takes_no_longer() {
        let Settled {
            mut seats,
            fan_out: _fan_out,
            now,
        } = settled();
        let (seat, claim) = seats.replace(&OLD_TOKEN, HOME).unwrap();
        seats.hold(NEW, seated(seat, NEW_TOKEN, Some(claim)), now);

        let early = seats.overdue(now);
        let late = seats.overdue(now + SWITCH_WITHIN);

        assert_eq!((early, late), (vec![], vec![OLD]));
    }

    #[test]
    fn a_reader_is_not_replaced_again_while_what_it_replaced_still_holds_the_seat() {
        let Settled {
            mut seats,
            fan_out,
            now,
        } = settled();
        let (seat, claim) = seats.replace(&OLD_TOKEN, HOME).unwrap();
        seats.hold(NEW, seated(seat.clone(), NEW_TOKEN, Some(claim)), now);

        let chained = seats.replace(&NEW_TOKEN, HOME).is_none();
        seats.vacate(OLD);
        let fan_out_left = seats.replace(&NEW_TOKEN, HOME).is_none();
        drop(fan_out);
        let (newer, claim) = seats.replace(&NEW_TOKEN, HOME).unwrap();
        seats.hold(NEWER, seated(newer, NEWER_TOKEN, Some(claim)), now);

        assert!(chained && fan_out_left);
        assert_eq!(seats.taken(), 1);
    }
}
