use {
    super::{
        door::{Gone, Ticket},
        push::Lane,
    },
    crate::landing::{Parting, Reader},
    std::{
        io, iter,
        sync::mpsc::{Receiver, Sender},
    },
};

/// How long the reaper keeps a failed lane before it destroys it: no time at all, except in a test that needs a closed connection to pin its staging for a while.
#[derive(Clone, Copy, Default)]
pub(super) struct Linger(#[cfg(test)] pub(super) std::time::Duration);

impl Linger {
    fn wait(self) {
        #[cfg(test)]
        std::thread::sleep(self.0);
    }
}

pub(super) trait Reapable {
    type Freed;

    /// Starts failing what the lane has posted; the device may still read what those posts named until `destroy` returns.
    fn fail(&self) -> io::Result<()>;

    fn ticket(&self) -> Ticket;

    /// Returns once the device no longer touches anything the lane posted.
    fn destroy(self) -> Self::Freed;
}

pub(super) struct Released<F> {
    pub(super) reader: Reader,
    pub(super) freed: F,
}

pub(super) struct Closing<L: Reapable = Lane> {
    lane: Option<L>,
    reader: Reader,
    parting: Parting,
    released: Sender<Released<L::Freed>>,
}

impl<L: Reapable> Closing<L> {
    pub(super) fn new(
        lane: L,
        reader: Reader,
        parting: Parting,
        released: Sender<Released<L::Freed>>,
    ) -> Self {
        Self {
            lane: Some(lane),
            reader,
            parting,
            released,
        }
    }

    fn fence(&self) {
        if let Some(lane) = &self.lane {
            let _ = lane.fail();
        }
    }

    fn finish(self, gone: &Sender<Gone>) {
        if let Some(lane) = &self.lane {
            let _ = gone.send(Gone {
                ticket: lane.ticket(),
                parting: self.parting,
            });
        }
    }
}

impl<L: Reapable> Drop for Closing<L> {
    fn drop(&mut self) {
        let Some(lane) = self.lane.take() else {
            return;
        };
        let released = Released {
            reader: self.reader,
            freed: lane.destroy(),
        };
        let _ = self.released.send(released);
    }
}

pub(super) struct Reaper<L: Reapable = Lane> {
    closing: Receiver<Closing<L>>,
    gone: Sender<Gone>,
    linger: Linger,
}

impl<L: Reapable> Reaper<L> {
    pub(super) fn new(closing: Receiver<Closing<L>>, gone: Sender<Gone>, linger: Linger) -> Self {
        Self {
            closing,
            gone,
            linger,
        }
    }

    pub(super) fn run(self) {
        while let Ok(first) = self.closing.recv() {
            let batch: Vec<_> = iter::once(first).chain(self.closing.try_iter()).collect();
            for closing in &batch {
                closing.fence();
            }
            self.linger.wait();
            for closing in batch {
                closing.finish(&self.gone);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::sync::{
            Arc, Mutex,
            mpsc::{self, TryRecvError},
        },
    };

    const READERS: u64 = 3;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Did {
        Failed(Ticket),
        Destroyed(Ticket),
    }

    type Log = Arc<Mutex<Vec<Did>>>;
    type Heard = Arc<Mutex<Receiver<Released<Ticket>>>>;

    struct Fake {
        ticket: Ticket,
        log: Log,
        released: Heard,
    }

    impl Fake {
        fn note(&self, did: Did) {
            self.log.lock().unwrap().push(did);
        }
    }

    impl Reapable for Fake {
        type Freed = Ticket;

        fn fail(&self) -> io::Result<()> {
            self.note(Did::Failed(self.ticket));
            Ok(())
        }

        fn ticket(&self) -> Ticket {
            self.ticket
        }

        fn destroy(self) -> Ticket {
            let early = self.released.lock().unwrap().try_recv().err();
            assert_eq!(
                early,
                Some(TryRecvError::Empty),
                "nothing is released while its lane is alive"
            );
            self.note(Did::Destroyed(self.ticket));
            self.ticket
        }
    }

    /// Every odd reader was cut, every even one parted.
    fn parting(ticket: Ticket) -> Parting {
        match ticket % 2 {
            0 => Parting::Parted,
            _ => Parting::Cut,
        }
    }

    fn closing(ticket: Ticket, log: &Log) -> (Closing<Fake>, Heard) {
        let (release, released) = mpsc::channel();
        let released = Arc::new(Mutex::new(released));
        let lane = Fake {
            ticket,
            log: Arc::clone(log),
            released: Arc::clone(&released),
        };
        (
            Closing::new(lane, Reader::from_bits(ticket), parting(ticket), release),
            released,
        )
    }

    fn released(heard: &Heard) -> Vec<(Reader, Ticket)> {
        let heard = heard.lock().unwrap();
        heard
            .try_iter()
            .map(|released| (released.reader, released.freed))
            .collect()
    }

    #[test]
    fn a_batch_is_failed_together_and_each_reader_released_only_after_its_lane_is_destroyed_and_reported_gone_as_it_parted()
     {
        let log = Log::default();
        let (close, closings) = mpsc::channel();
        let (gone, heard) = mpsc::channel();
        let mut waiting = Vec::new();
        for ticket in 0..READERS {
            let (closing, released) = closing(ticket, &log);
            close.send(closing).unwrap();
            waiting.push(released);
        }
        drop(close);

        Reaper::new(closings, gone, Linger::default()).run();

        let failed = (0..READERS).map(Did::Failed);
        let destroyed = (0..READERS).map(Did::Destroyed);
        assert_eq!(
            *log.lock().unwrap(),
            failed.chain(destroyed).collect::<Vec<_>>()
        );
        let gone = (0..READERS).map(|ticket| Gone {
            ticket,
            parting: parting(ticket),
        });
        assert_eq!(
            heard.try_iter().collect::<Vec<_>>(),
            gone.collect::<Vec<_>>()
        );
        for (ticket, heard) in (0..READERS).zip(&waiting) {
            assert_eq!(released(heard), [(Reader::from_bits(ticket), ticket)]);
        }
    }

    #[test]
    fn a_closing_the_reaper_never_received_still_destroys_its_lane_before_it_releases() {
        let log = Log::default();
        let (closing, heard) = closing(0, &log);

        drop(closing);

        assert_eq!(*log.lock().unwrap(), [Did::Destroyed(0)]);
        assert_eq!(released(&heard), [(Reader::from_bits(0), 0)]);
    }
}
