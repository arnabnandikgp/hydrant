//! Every interleaving of the arming, on a machine whose writer has a store buffer.
//!
//! The model is the order of the steps that `arm` documents and no more: the writer's store of the head goes to a buffer that drains at any later moment, its loads read the buffer first, and its barriers and locked operations wait for the buffer to be empty. A reader's stores are all locked operations, or have a barrier after them, so they reach memory at once. A reader's barrier is a step that can only be taken at a moment the writer's buffer is empty.
//!
//! A wake is lost in a world where the writer has published everything, its buffer is empty, and a reader sleeps on a head that is not the last one with no wake on its way. The search visits every world reachable, and the same search finds a lost wake in each protocol that leaves one of the steps out.

use {
    super::super::{ARMED, ARMING, ARMING_STEP, PINNED, UNARMED, state},
    std::collections::HashSet,
};

const READERS: usize = 2;
const PUBLISHES: u8 = 3;
const PARKS: u8 = 2;
/// The writer of the model disarms after every publish that woke nobody, so that the disarm races every park.
const QUIET: u8 = 1;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Protocol {
    /// The protocol as written.
    Sound,
    /// The writer runs its barrier with every publish, as where the kernel gives none from outside.
    Pinned,
    /// The reader loads the head without making the writer cross a barrier.
    NoCrossing,
    /// The reader takes a word another reader is still arming for armed.
    TrustsArming,
    /// The reader looks at the arming before it stores its flag.
    ArmsBeforeFlag,
    /// The writer disarms without looking for a flag afterwards.
    BlindDisarm,
    /// The writer runs its barrier with every publish, and a follower stores its tag over a newer one, as followers did before the arming.
    PinnedOverwritingTag,
    /// The reader that crossed a barrier says so of whatever arming it finds, and not only of the one it crossed for.
    PromotesAnyArming,
}

/// What a reader leaves for the writer: a bit of its own, as a port, or one tag shared by all, with a sleep the kernel refuses when the head moved, as a follower.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Flags {
    Bits,
    Tag,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum WriterAt {
    Store,
    LoadArmed,
    Barrier,
    Look(usize),
    Wake(usize),
    Clear,
    Tally,
    Disarm,
    Recheck(usize),
    Rearm,
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum ReaderAt {
    Read,
    Flag,
    LoadArmed,
    Claim,
    Cross,
    Promote,
    LoadHead,
    Sleep,
    Asleep,
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Reader {
    at: ReaderAt,
    seen: u8,
    parks: u8,
    arming: u64,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct World {
    head: u8,
    armed: u64,
    bits: [bool; READERS],
    tag: u8,
    woken: [bool; READERS],
    buffer: Vec<u8>,
    writer: WriterAt,
    published: u8,
    quiet: u8,
    found: bool,
    seen_tag: u8,
    readers: [Reader; READERS],
}

const fn tag(head: u8) -> u8 {
    head + 1
}

impl World {
    fn new(protocol: Protocol) -> Self {
        Self {
            head: 0,
            armed: match protocol {
                Protocol::Pinned | Protocol::PinnedOverwritingTag => PINNED,
                _ => UNARMED,
            },
            bits: [false; READERS],
            tag: 0,
            woken: [false; READERS],
            buffer: Vec::new(),
            writer: WriterAt::Store,
            published: 0,
            quiet: 0,
            found: false,
            seen_tag: 0,
            readers: [Reader {
                at: ReaderAt::Read,
                seen: 0,
                parks: PARKS,
                arming: 0,
            }; READERS],
        }
    }

    fn drained(&self) -> bool {
        self.buffer.is_empty()
    }

    fn next_publish(&mut self) {
        self.published += 1;
        self.writer = match self.published == PUBLISHES {
            true => WriterAt::Done,
            false => WriterAt::Store,
        };
    }

    fn drain_one(&self) -> Option<Self> {
        (!self.drained()).then(|| {
            let mut next = self.clone();
            next.head = next.buffer.remove(0);
            next
        })
    }

    fn writer_step(&self, protocol: Protocol, flags: Flags) -> Option<Self> {
        let mut next = self.clone();
        let last = match flags {
            Flags::Bits => READERS,
            Flags::Tag => 1,
        };
        match self.writer {
            WriterAt::Store => {
                next.buffer.push(self.published + 1);
                next.writer = WriterAt::LoadArmed;
            }
            WriterAt::LoadArmed if state(self.armed) == UNARMED => next.next_publish(),
            WriterAt::LoadArmed => next.writer = WriterAt::Barrier,
            WriterAt::Barrier if !self.drained() => return None,
            WriterAt::Barrier => {
                next.found = false;
                next.writer = WriterAt::Look(0);
            }
            WriterAt::Look(at) if at == last => next.writer = WriterAt::Tally,
            WriterAt::Look(at) => match flags {
                Flags::Bits if self.bits[at] => {
                    next.bits[at] = false;
                    next.found = true;
                    next.writer = WriterAt::Wake(at);
                }
                Flags::Tag if self.tag != 0 => {
                    next.seen_tag = self.tag;
                    next.found = true;
                    next.writer = WriterAt::Wake(at);
                }
                _ => next.writer = WriterAt::Look(at + 1),
            },
            WriterAt::Wake(at) => match flags {
                Flags::Bits => {
                    next.woken[at] = true;
                    next.writer = WriterAt::Look(at + 1);
                }
                Flags::Tag => {
                    for (woken, reader) in next.woken.iter_mut().zip(&self.readers) {
                        *woken |= reader.at == ReaderAt::Asleep;
                    }
                    next.writer = WriterAt::Clear;
                }
            },
            WriterAt::Clear => {
                if self.seen_tag != tag(self.published + 1) && self.tag == self.seen_tag {
                    next.tag = 0;
                }
                next.writer = WriterAt::Tally;
            }
            WriterAt::Tally => {
                next.quiet = match self.found {
                    true => 0,
                    false => self.quiet + 1,
                };
                match next.quiet >= QUIET {
                    true => {
                        next.quiet = 0;
                        next.writer = WriterAt::Disarm;
                    }
                    false => next.next_publish(),
                }
            }
            WriterAt::Disarm if !matches!(state(self.armed), ARMING | ARMED) => {
                next.next_publish();
            }
            WriterAt::Disarm => {
                next.armed &= !(ARMING | ARMED);
                match protocol {
                    Protocol::BlindDisarm => next.next_publish(),
                    _ => next.writer = WriterAt::Recheck(0),
                }
            }
            WriterAt::Recheck(at) if at == last => next.next_publish(),
            WriterAt::Recheck(at) => {
                let set = match flags {
                    Flags::Bits => self.bits[at],
                    Flags::Tag => self.tag != 0,
                };
                next.writer = match set {
                    true => WriterAt::Rearm,
                    false => WriterAt::Recheck(at + 1),
                };
            }
            WriterAt::Rearm => {
                if state(self.armed) == UNARMED {
                    next.armed |= ARMED;
                }
                next.next_publish();
            }
            WriterAt::Done => return None,
        }
        Some(next)
    }

    fn reader_step(&self, index: usize, protocol: Protocol, flags: Flags) -> Option<Self> {
        let mut next = self.clone();
        let reader = self.readers[index];
        let moved = &mut next.readers[index];
        let after_flag = match protocol {
            Protocol::ArmsBeforeFlag => ReaderAt::LoadHead,
            _ => ReaderAt::LoadArmed,
        };
        let after_arming = match protocol {
            Protocol::ArmsBeforeFlag => ReaderAt::Flag,
            _ => ReaderAt::LoadHead,
        };
        match reader.at {
            ReaderAt::Read if reader.parks == 0 => moved.at = ReaderAt::Done,
            ReaderAt::Read => {
                moved.seen = self.head;
                moved.at = match protocol {
                    Protocol::ArmsBeforeFlag => ReaderAt::LoadArmed,
                    _ => ReaderAt::Flag,
                };
            }
            ReaderAt::Flag => {
                next.woken[index] = false;
                match flags {
                    Flags::Bits => next.bits[index] = true,
                    Flags::Tag if protocol == Protocol::PinnedOverwritingTag => {
                        next.tag = tag(reader.seen);
                    }
                    Flags::Tag => next.tag = self.tag.max(tag(reader.seen)),
                }
                moved.at = after_flag;
            }
            ReaderAt::LoadArmed => {
                moved.arming = self.armed;
                moved.at = match state(self.armed) {
                    ARMED | PINNED => after_arming,
                    ARMING if protocol == Protocol::TrustsArming => after_arming,
                    UNARMED => ReaderAt::Claim,
                    _ => ReaderAt::Cross,
                };
            }
            ReaderAt::Claim if self.armed == reader.arming => {
                next.armed = (self.armed | ARMING) + ARMING_STEP;
                moved.arming = next.armed;
                moved.at = ReaderAt::Cross;
            }
            ReaderAt::Claim => moved.at = ReaderAt::LoadArmed,
            ReaderAt::Cross if protocol != Protocol::NoCrossing && !self.drained() => return None,
            ReaderAt::Cross => moved.at = ReaderAt::Promote,
            ReaderAt::Promote => {
                let any = protocol == Protocol::PromotesAnyArming && state(self.armed) == ARMING;
                if self.armed == reader.arming || any {
                    next.armed ^= ARMING ^ ARMED;
                }
                moved.arming = 0;
                moved.at = after_arming;
            }
            ReaderAt::LoadHead => {
                moved.parks -= 1;
                moved.at = match (self.head == reader.seen, flags) {
                    (false, _) => ReaderAt::Read,
                    (true, Flags::Bits) => ReaderAt::Asleep,
                    (true, Flags::Tag) => ReaderAt::Sleep,
                };
            }
            ReaderAt::Sleep => {
                moved.at = match self.head == reader.seen {
                    true => ReaderAt::Asleep,
                    false => ReaderAt::Read,
                };
            }
            ReaderAt::Asleep if !self.woken[index] => return None,
            ReaderAt::Asleep => {
                next.woken[index] = false;
                moved.at = ReaderAt::Read;
            }
            ReaderAt::Done => return None,
        }
        Some(next)
    }

    fn lost_a_wake(&self) -> bool {
        self.writer == WriterAt::Done
            && self.drained()
            && self.readers.iter().zip(self.woken).any(|(reader, woken)| {
                reader.at == ReaderAt::Asleep && !woken && reader.seen != self.head
            })
    }
}

struct Searched {
    worlds: usize,
    lost: bool,
}

fn search(protocol: Protocol, flags: Flags) -> Searched {
    let start = World::new(protocol);
    let mut seen = HashSet::from([start.clone()]);
    let mut open = vec![start];
    let mut lost = false;
    while let Some(world) = open.pop() {
        lost |= world.lost_a_wake();
        if lost {
            break;
        }
        let steps = (0..READERS)
            .map(|index| world.reader_step(index, protocol, flags))
            .chain([world.writer_step(protocol, flags), world.drain_one()]);
        for next in steps.flatten() {
            if seen.insert(next.clone()) {
                open.push(next);
            }
        }
    }
    Searched {
        worlds: seen.len(),
        lost,
    }
}

#[test]
fn no_interleaving_of_the_arming_loses_a_wake_for_ports_or_for_followers() {
    for flags in [Flags::Bits, Flags::Tag] {
        for protocol in [Protocol::Pinned, Protocol::Sound] {
            let searched = search(protocol, flags);

            assert!(!searched.lost);
            assert!(searched.worlds > 1_000);
        }
    }
}

#[test]
fn the_search_finds_the_wake_lost_by_each_protocol_that_leaves_a_step_out() {
    for flags in [Flags::Bits, Flags::Tag] {
        for protocol in [
            Protocol::NoCrossing,
            Protocol::TrustsArming,
            Protocol::ArmsBeforeFlag,
            Protocol::BlindDisarm,
            Protocol::PromotesAnyArming,
        ] {
            assert!(search(protocol, flags).lost);
        }
    }
}

#[test]
fn a_tag_stored_over_a_newer_one_loses_a_wake_even_when_the_writer_runs_its_barrier_every_time() {
    assert!(search(Protocol::PinnedOverwritingTag, Flags::Tag).lost);
    assert!(!search(Protocol::PinnedOverwritingTag, Flags::Bits).lost);
}
