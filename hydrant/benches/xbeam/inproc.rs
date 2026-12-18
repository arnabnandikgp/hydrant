//! Three more in-process broadcasts, readers as threads of the producer's process, measured as the crossbeam contenders are:
//!
//! - `tokio::sync::broadcast`: one ring of `Arc<[u8]>` that every receiver reads; the sender never waits, and a receiver the ring laps is told how many messages it lost (`Lagged`).
//! - the `disruptor` crate (LMAX style): a ring of preallocated slots the producer copies each message into; every reader is an event poller with its own cursor, and the producer waits for the slowest one.
//! - the `bus` crate: one ring of `Arc<[u8]>` that every reader reads; a full ring makes the producer wait or, with `try_broadcast`, refuses the message for every reader.

use {
    crate::common::{Header, Mode, Sink, Stall, Tally, checksum, now_ns},
    std::{
        hint::spin_loop,
        sync::{Arc, Barrier},
        thread::{self, JoinHandle},
        time::Duration,
    },
};

type Message = Arc<[u8]>;

fn consume(tally: &mut Tally, message: &[u8]) -> bool {
    let header = Header::read(message);
    tally.sum ^= checksum(message);
    tally.on_message(header, now_ns())
}

/// Starts one pinned reader thread per CPU, each running `read` on its own handle, and returns once all of them are ready.
fn spawn_readers<H: Send + 'static>(
    cpus: &[Option<usize>],
    stall: &[Option<Stall>],
    mut handle: impl FnMut() -> H,
    read: fn(H, Mode, Tally) -> Tally,
    mode: Mode,
) -> Vec<JoinHandle<Tally>> {
    let barrier = Arc::new(Barrier::new(cpus.len() + 1));
    let readers = cpus
        .iter()
        .zip(stall)
        .map(|(&cpu, &stall)| {
            let mine = handle();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                hydrant::pin::current_thread(cpu);
                let tally = Tally::new(stall);
                barrier.wait();
                read(mine, mode, tally)
            })
        })
        .collect();
    barrier.wait();
    readers
}

fn join(readers: Vec<JoinHandle<Tally>>) -> Vec<Tally> {
    readers
        .into_iter()
        .map(|reader| reader.join().unwrap())
        .collect()
}

/// `tokio::sync::broadcast::channel`: one sender, one receiver per reader thread, outside any runtime.
///
/// Spin polls `try_recv`; block calls `blocking_recv`, which parks the thread until the sender wakes it. The sender never waits: a receiver the ring laps gets `Lagged(n)` and goes on from the oldest message still held, so a slow reader loses messages and is told how many. `--lossless` (and the unpaced rate) has the producer wait until `Sender::len`, the messages the slowest receiver has not read, is below the ring's length before each send: tokio offers no blocking send, and that is the cheapest way to emulate one.
pub struct TokioBroadcast {
    sender: tokio::sync::broadcast::Sender<Message>,
    held: usize,
    readers: Vec<JoinHandle<Tally>>,
}

impl TokioBroadcast {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        let (sender, first) = tokio::sync::broadcast::channel::<Message>(capacity);
        let mut first = Some(first);
        let readers = spawn_readers(
            cpus,
            stall,
            || first.take().unwrap_or_else(|| sender.subscribe()),
            Self::read,
            mode,
        );
        Self {
            sender,
            held: capacity.next_power_of_two(),
            readers,
        }
    }

    fn read(
        mut receiver: tokio::sync::broadcast::Receiver<Message>,
        mode: Mode,
        mut tally: Tally,
    ) -> Tally {
        use tokio::sync::broadcast::error::{RecvError, TryRecvError};
        loop {
            let message = match mode {
                Mode::Spin => match receiver.try_recv() {
                    Ok(message) => message,
                    Err(TryRecvError::Empty) => {
                        spin_loop();
                        continue;
                    }
                    Err(TryRecvError::Lagged(_)) => {
                        tally.lapped += 1;
                        continue;
                    }
                    Err(TryRecvError::Closed) => return tally,
                },
                Mode::Block => match receiver.blocking_recv() {
                    Ok(message) => message,
                    Err(RecvError::Lagged(_)) => {
                        tally.lapped += 1;
                        continue;
                    }
                    Err(RecvError::Closed) => return tally,
                },
            };
            if consume(&mut tally, &message) {
                return tally;
            }
        }
    }
}

impl Sink for TokioBroadcast {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        if lossless {
            while self.sender.len() >= self.held {
                spin_loop();
            }
        }
        self.sender.send(Arc::from(msg)).unwrap();
        0
    }

    fn drops(&self) -> Vec<u64> {
        vec![0; self.readers.len()]
    }

    fn footprint(&self) -> usize {
        0
    }

    fn finish(mut self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.publish(msg, true);
        join(self.readers)
    }
}

/// How long a disruptor reader in block mode sleeps when nothing is there: the crate's `Sleep` wait strategy, which has no wake-up.
const DISRUPTOR_SLEEP: Duration = Duration::from_micros(50);

type Slot = Box<[u8]>;
type Poller = disruptor::EventPoller<Slot, disruptor::SingleProducerBarrier>;

/// The `disruptor` crate: a single producer and one event poller per reader thread, every poller seeing every event.
///
/// Each slot is a preallocated `size`-byte buffer the producer copies the message into, as the LMAX design has it; the reader reads the bytes in place. Spin polls without pause (the `BusySpin` strategy); the crate has no strategy that wakes a reader, so block sleeps `DISRUPTOR_SLEEP` whenever the poll finds nothing (its `Sleep` strategy). A reader releases a batch only once it has read all of it, and the producer may not pass the slowest reader: a stalled reader stops the producer, which then waits (`publish`) or has every reader miss the message (`try_publish`).
pub struct Disruptor {
    producer: disruptor::SingleProducer<Slot, disruptor::MultiConsumerBarrier>,
    slots: usize,
    size: usize,
    refused: u64,
    readers: Vec<JoinHandle<Tally>>,
}

impl Disruptor {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        size: usize,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        let slots = capacity.next_power_of_two();
        let mut builder = disruptor::build_single_producer(
            slots,
            || vec![0u8; size].into_boxed_slice(),
            disruptor::BusySpin,
        )
        .with_multi_consumer();
        let mut pollers = Vec::with_capacity(cpus.len());
        for _ in cpus {
            let (poller, next) = builder.new_event_poller();
            pollers.push(poller);
            builder = next;
        }
        let producer = builder.build();
        let mut pollers = pollers.into_iter();
        let readers = spawn_readers(cpus, stall, || pollers.next().unwrap(), Self::read, mode);
        Self {
            producer,
            slots,
            size,
            refused: 0,
            readers,
        }
    }

    fn read(mut poller: Poller, mode: Mode, mut tally: Tally) -> Tally {
        use disruptor::Polling;
        loop {
            match poller.poll() {
                Ok(mut batch) => {
                    let mut stop = false;
                    for slot in &mut batch {
                        stop |= consume(&mut tally, slot);
                    }
                    drop(batch);
                    if stop {
                        return tally;
                    }
                }
                Err(Polling::NoEvents) => match mode {
                    Mode::Spin => spin_loop(),
                    Mode::Block => thread::sleep(DISRUPTOR_SLEEP),
                },
                Err(Polling::Shutdown) => return tally,
            }
        }
    }
}

impl Sink for Disruptor {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        use disruptor::Producer;
        let fill = |slot: &mut Slot| slot.copy_from_slice(msg);
        if lossless {
            self.producer.publish(fill);
            return 0;
        }
        match self.producer.try_publish(fill) {
            Ok(_) => 0,
            Err(disruptor::RingBufferFull) => {
                self.refused += 1;
                self.readers.len() as u64
            }
        }
    }

    fn drops(&self) -> Vec<u64> {
        vec![self.refused; self.readers.len()]
    }

    fn footprint(&self) -> usize {
        self.slots * self.size
    }

    fn finish(mut self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.publish(msg, true);
        let Self {
            producer, readers, ..
        } = *self;
        let tallies = join(readers);
        drop(producer);
        tallies
    }
}

/// The `bus` crate: one `Bus<Arc<[u8]>>` and one `BusReader` per reader thread.
///
/// Spin polls `try_recv`; block calls `recv`, which spins briefly and then parks for at most 100 µs at a time, the producer handing it to the crate's unparking thread to wake. A full ring makes `broadcast` wait for the slowest reader (it parks too) and `try_broadcast` refuse the message for every reader.
pub struct Bus {
    bus: bus::Bus<Message>,
    refused: u64,
    readers: Vec<JoinHandle<Tally>>,
}

impl Bus {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        // `Bus::new` starts the crate's unparking thread, which inherits the affinity of the thread that calls it: from the producer's thread, pinned to the producer's CPU, it would wait behind the producer's pacing spin and wake no reader before the reader's own 100 µs park timeout. It is created on the first reader's CPU instead, where the readers that need it are parked.
        let home = cpus.first().copied().flatten();
        let mut bus = thread::spawn(move || {
            hydrant::pin::current_thread(home);
            bus::Bus::new(capacity)
        })
        .join()
        .unwrap();
        let readers = spawn_readers(cpus, stall, || bus.add_rx(), Self::read, mode);
        Self {
            bus,
            refused: 0,
            readers,
        }
    }

    fn read(mut reader: bus::BusReader<Message>, mode: Mode, mut tally: Tally) -> Tally {
        use std::sync::mpsc::TryRecvError;
        loop {
            let message = match mode {
                Mode::Spin => match reader.try_recv() {
                    Ok(message) => message,
                    Err(TryRecvError::Empty) => {
                        spin_loop();
                        continue;
                    }
                    Err(TryRecvError::Disconnected) => return tally,
                },
                Mode::Block => match reader.recv() {
                    Ok(message) => message,
                    Err(_) => return tally,
                },
            };
            if consume(&mut tally, &message) {
                return tally;
            }
        }
    }
}

impl Sink for Bus {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        let message: Message = Arc::from(msg);
        if lossless {
            self.bus.broadcast(message);
            return 0;
        }
        match self.bus.try_broadcast(message) {
            Ok(()) => 0,
            Err(_) => {
                self.refused += 1;
                self.readers.len() as u64
            }
        }
    }

    fn drops(&self) -> Vec<u64> {
        vec![self.refused; self.readers.len()]
    }

    fn footprint(&self) -> usize {
        0
    }

    fn finish(mut self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.publish(msg, true);
        let Self { bus, readers, .. } = *self;
        let tallies = join(readers);
        drop(bus);
        tallies
    }
}
