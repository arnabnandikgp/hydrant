use {
    hydrant::shutdown::Trigger,
    std::{convert::Infallible, sync::mpsc},
};

pub type Open = mpsc::Sender<Infallible>;

pub struct Listeners {
    stop: Trigger,
    closed: mpsc::Receiver<Infallible>,
}

impl Listeners {
    pub fn stopped_by(stop: Trigger) -> (Self, Open) {
        let (open, closed) = mpsc::channel();
        (Self { stop, closed }, open)
    }

    pub fn close(&self) {
        self.stop.request();
        let _ = self.closed.recv();
    }
}
