use {
    super::{door::Ticket, push::Lane},
    crate::landing::Reader,
    std::{
        iter,
        sync::mpsc::{Receiver, Sender},
    },
};

pub(super) struct Closing {
    lane: Lane,
    reader: Reader,
    released: Sender<Reader>,
}

impl Closing {
    pub(super) fn new(lane: Lane, reader: Reader, released: Sender<Reader>) -> Self {
        Self {
            lane,
            reader,
            released,
        }
    }

    fn fence(&self) {
        if self.lane.fail().is_ok() {
            self.release();
        }
    }

    fn finish(self, gone: &Sender<Ticket>) {
        let _ = gone.send(self.lane.ticket());
        let Self {
            lane,
            reader,
            released,
        } = self;
        drop(lane);
        let _ = released.send(reader);
    }

    fn release(&self) {
        let _ = self.released.send(self.reader);
    }
}

pub(super) struct Reaper {
    closing: Receiver<Closing>,
    gone: Sender<Ticket>,
}

impl Reaper {
    pub(super) fn new(closing: Receiver<Closing>, gone: Sender<Ticket>) -> Self {
        Self { closing, gone }
    }

    pub(super) fn run(self) {
        while let Ok(first) = self.closing.recv() {
            let batch: Vec<_> = iter::once(first).chain(self.closing.try_iter()).collect();
            for closing in &batch {
                closing.fence();
            }
            for closing in batch {
                closing.finish(&self.gone);
            }
        }
    }
}
