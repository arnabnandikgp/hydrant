//! shaq's broadcast queue, the hop from the validator to hydrant's daemon: a ring of fixed 512-byte cells in shared memory, an update cut into consecutive cells and published as one batch, as hydrant's lane does. Each reader holds a cursor that the producer may not overrun, so a full ring refuses the publish for every reader.

use {
    crate::{
        child::{self, Children},
        common::{Header, Mode, ShmDir, Sink, Stall, Tally, checksum, now_ns},
        journal::child_args,
    },
    shaq::broadcast::{Broadcast, BroadcastConfig, Consumer, Producer},
    std::{
        fs::{File, OpenOptions},
        hint::spin_loop,
        num::NonZeroUsize,
        path::Path,
        ptr,
        sync::{Arc, Barrier},
        thread::{self, JoinHandle},
        time::Duration,
    },
};

const CELL: usize = 512;
const CELL_HEAD: usize = 16;
const CHUNK: usize = CELL - CELL_HEAD;
const WAIT: Duration = Duration::from_millis(50);

type Cell = [u8; CELL];

pub fn cells_for(size: usize) -> usize {
    size.div_ceil(CHUNK)
}

fn queue_file(path: &Path, create: bool) -> File {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(create)
        .open(path)
        .unwrap()
}

/// Reads every cell of the batches the consumer reserves and counts a message at its last cell.
fn follow(mut consumer: Consumer<Cell>, mode: Mode, mut tally: Tally) -> Tally {
    let most = NonZeroUsize::new(consumer.capacity()).unwrap();
    let mut header = None;
    loop {
        let batch = match mode {
            Mode::Spin => consumer.try_reserve_read_batch(most),
            Mode::Block => consumer.reserve_read_batch_timeout(most, WAIT).ok(),
        };
        let Some(batch) = batch else {
            spin_loop();
            continue;
        };
        let (first, second) = batch.as_slices();
        let mut stop = false;
        for cell in first.iter().chain(second) {
            let word = |at: usize| u32::from_le_bytes(cell[at..at + 4].try_into().unwrap());
            let (index, count, len) = (word(0), word(4), word(8) as usize);
            let data = &cell[CELL_HEAD..CELL_HEAD + len];
            if index == 0 {
                header = Some(Header::read(data));
            }
            tally.sum ^= checksum(data);
            if index + 1 == count
                && let Some(done) = header.take()
            {
                stop |= tally.on_message(done, now_ns());
            }
        }
        drop(batch);
        if stop {
            return tally;
        }
    }
}

struct Publish {
    producer: Producer<Cell>,
    refused: u64,
}

fn ring_bytes(producer: &Producer<Cell>) -> usize {
    producer.capacity() * CELL
}

impl Publish {
    fn put(&mut self, msg: &[u8], lossless: bool) -> bool {
        let count = cells_for(msg.len());
        let cells = NonZeroUsize::new(count).unwrap();
        loop {
            // SAFETY: every cell of the batch is written in full below before it is published
            if let Some(mut batch) = unsafe { self.producer.try_reserve_write_batch(cells) } {
                for (index, chunk) in msg.chunks(CHUNK).enumerate() {
                    // SAFETY: `index < count`, the length of the batch
                    let cell = unsafe { batch.as_mut(index) }.as_mut_ptr().cast::<u8>();
                    let mut head = [0u8; CELL_HEAD];
                    head[0..4].copy_from_slice(&(index as u32).to_le_bytes());
                    head[4..8].copy_from_slice(&(count as u32).to_le_bytes());
                    head[8..12].copy_from_slice(&(chunk.len() as u32).to_le_bytes());
                    // SAFETY: the cell is CELL bytes long and reserved for this producer; head, chunk and tail fill it exactly
                    unsafe {
                        ptr::copy_nonoverlapping(head.as_ptr(), cell, CELL_HEAD);
                        ptr::copy_nonoverlapping(chunk.as_ptr(), cell.add(CELL_HEAD), chunk.len());
                        ptr::write_bytes(cell.add(CELL_HEAD + chunk.len()), 0, CHUNK - chunk.len());
                    }
                }
                batch.publish();
                return true;
            }
            if !lossless {
                self.refused += 1;
                return false;
            }
            spin_loop();
        }
    }
}

fn config(size: usize, capacity: usize, readers: usize) -> BroadcastConfig {
    BroadcastConfig {
        capacity: (capacity * cells_for(size)).next_power_of_two(),
        producer_slots: 1,
        consumer_slots: readers,
    }
}

/// Readers as threads of the producer's process.
pub struct Threads {
    publish: Publish,
    readers: Vec<JoinHandle<Tally>>,
    _dir: ShmDir,
}

impl Threads {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        size: usize,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        let dir = ShmDir::new("shaq");
        let file = queue_file(&dir.0.join("queue"), true);
        // SAFETY: the file is new and every handle uses `Cell`, plain bytes
        let broadcast =
            unsafe { Broadcast::<Cell>::create(&file, config(size, capacity, cpus.len())) }
                .unwrap();
        let barrier = Arc::new(Barrier::new(cpus.len() + 1));
        let readers = cpus
            .iter()
            .zip(stall)
            .map(|(&cpu, &stall)| {
                let consumer = broadcast.consumer().unwrap();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    hydrant::pin::current_thread(cpu);
                    barrier.wait();
                    follow(consumer, mode, Tally::new(stall))
                })
            })
            .collect();
        let producer = broadcast.producer().unwrap();
        barrier.wait();
        Self {
            publish: Publish {
                producer,
                refused: 0,
            },
            readers,
            _dir: dir,
        }
    }
}

impl Sink for Threads {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        match self.publish.put(msg, lossless) {
            true => 0,
            false => self.readers.len() as u64,
        }
    }

    fn drops(&self) -> Vec<u64> {
        vec![self.publish.refused; self.readers.len()]
    }

    fn footprint(&self) -> usize {
        ring_bytes(&self.publish.producer)
    }

    fn finish(mut self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.publish.put(msg, true);
        self.readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect()
    }
}

/// Readers as processes that join the queue file, as hydrant's daemon does.
pub struct Processes {
    publish: Publish,
    children: Children,
    readers: usize,
    _dir: ShmDir,
}

impl Processes {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        size: usize,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        let dir = ShmDir::new("shaq");
        let path = dir.0.join("queue");
        let file = queue_file(&path, true);
        // SAFETY: the file is new and every handle uses `Cell`, plain bytes
        let broadcast =
            unsafe { Broadcast::<Cell>::create(&file, config(size, capacity, cpus.len())) }
                .unwrap();
        let children = Children::spawn(
            cpus.iter()
                .zip(stall)
                .map(|(cpu, stall)| child_args("shaq-reader", &path, mode, *cpu, *stall))
                .collect(),
        );
        let producer = broadcast.producer().unwrap();
        Self {
            publish: Publish {
                producer,
                refused: 0,
            },
            children,
            readers: cpus.len(),
            _dir: dir,
        }
    }
}

impl Sink for Processes {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        match self.publish.put(msg, lossless) {
            true => 0,
            false => self.readers as u64,
        }
    }

    fn drops(&self) -> Vec<u64> {
        vec![self.publish.refused; self.readers]
    }

    fn footprint(&self) -> usize {
        ring_bytes(&self.publish.producer)
    }

    fn finish(mut self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.publish.put(msg, true);
        self.children.collect()
    }
}

/// The reader process of [`Processes`].
pub fn reader_main(path: &Path, mode: Mode, cpu: Option<usize>, stall: Option<Stall>) {
    hydrant::pin::current_thread(cpu);
    let file = queue_file(path, false);
    // SAFETY: the producer created the queue with `Cell`
    let consumer = unsafe { Consumer::<Cell>::join(&file) }.unwrap();
    child::ready();
    let tally = follow(consumer, mode, Tally::new(stall));
    child::report(&tally);
}
