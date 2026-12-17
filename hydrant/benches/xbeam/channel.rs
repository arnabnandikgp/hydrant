//! The in-process fan-out a Geyser plugin does: one bounded queue per consumer thread, each given a clone of one `Arc<[u8]>`.

use {
    crate::common::{Header, Mode, Sink, Stall, Tally, checksum, now_ns},
    crossbeam_channel::{Sender, TryRecvError, bounded},
    crossbeam_queue::ArrayQueue,
    std::{
        hint::spin_loop,
        sync::{Arc, Barrier},
        thread::{self, JoinHandle},
    },
};

type Message = Arc<[u8]>;

fn consume(tally: &mut Tally, message: &[u8]) -> bool {
    let header = Header::read(message);
    tally.sum ^= checksum(message);
    tally.on_message(header, now_ns())
}

/// `crossbeam_channel::bounded`, one per reader.
pub struct Channel {
    senders: Vec<Sender<Message>>,
    readers: Vec<JoinHandle<Tally>>,
    drops: Vec<u64>,
}

impl Channel {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        let barrier = Arc::new(Barrier::new(cpus.len() + 1));
        let (senders, readers) = cpus
            .iter()
            .zip(stall)
            .map(|(&cpu, &stall)| {
                let (sender, receiver) = bounded::<Message>(capacity);
                let barrier = Arc::clone(&barrier);
                let reader = thread::spawn(move || {
                    hydrant::pin::current_thread(cpu);
                    let mut tally = Tally::new(stall);
                    barrier.wait();
                    match mode {
                        Mode::Spin => loop {
                            match receiver.try_recv() {
                                Ok(message) => {
                                    if consume(&mut tally, &message) {
                                        break;
                                    }
                                }
                                Err(TryRecvError::Empty) => spin_loop(),
                                Err(TryRecvError::Disconnected) => break,
                            }
                        },
                        Mode::Block => {
                            while let Ok(message) = receiver.recv() {
                                if consume(&mut tally, &message) {
                                    break;
                                }
                            }
                        }
                    }
                    tally
                });
                (sender, reader)
            })
            .unzip();
        barrier.wait();
        Self {
            drops: vec![0; cpus.len()],
            senders,
            readers,
        }
    }
}

impl Sink for Channel {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        let message: Message = Arc::from(msg);
        let mut dropped = 0;
        for (sender, drops) in self.senders.iter().zip(&mut self.drops) {
            if lossless {
                sender.send(Arc::clone(&message)).unwrap();
            } else if sender.try_send(Arc::clone(&message)).is_err() {
                *drops += 1;
                dropped += 1;
            }
        }
        dropped
    }

    fn drops(&self) -> Vec<u64> {
        self.drops.clone()
    }

    fn footprint(&self) -> usize {
        0
    }

    fn finish(mut self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.publish(msg, true);
        self.senders.clear();
        self.readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect()
    }
}

/// `crossbeam_queue::ArrayQueue`, one per reader. It has no blocking pop, so its readers only spin.
pub struct Queue {
    queues: Vec<Arc<ArrayQueue<Message>>>,
    readers: Vec<JoinHandle<Tally>>,
    drops: Vec<u64>,
}

impl Queue {
    pub fn new(cpus: &[Option<usize>], capacity: usize, stall: &[Option<Stall>]) -> Self {
        let barrier = Arc::new(Barrier::new(cpus.len() + 1));
        let (queues, readers) = cpus
            .iter()
            .zip(stall)
            .map(|(&cpu, &stall)| {
                let queue = Arc::new(ArrayQueue::<Message>::new(capacity));
                let barrier = Arc::clone(&barrier);
                let theirs = Arc::clone(&queue);
                let reader = thread::spawn(move || {
                    hydrant::pin::current_thread(cpu);
                    let mut tally = Tally::new(stall);
                    barrier.wait();
                    loop {
                        match theirs.pop() {
                            Some(message) => {
                                if consume(&mut tally, &message) {
                                    break;
                                }
                            }
                            None => spin_loop(),
                        }
                    }
                    tally
                });
                (queue, reader)
            })
            .unzip();
        barrier.wait();
        Self {
            drops: vec![0; cpus.len()],
            queues,
            readers,
        }
    }
}

impl Sink for Queue {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        let message: Message = Arc::from(msg);
        let mut dropped = 0;
        for (queue, drops) in self.queues.iter().zip(&mut self.drops) {
            let mut item = Arc::clone(&message);
            loop {
                match queue.push(item) {
                    Ok(()) => break,
                    Err(back) if lossless => {
                        item = back;
                        spin_loop();
                    }
                    Err(_) => {
                        *drops += 1;
                        dropped += 1;
                        break;
                    }
                }
            }
        }
        dropped
    }

    fn drops(&self) -> Vec<u64> {
        self.drops.clone()
    }

    fn footprint(&self) -> usize {
        0
    }

    fn finish(mut self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.publish(msg, true);
        self.readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect()
    }
}
