use std::mem;

const BITS: usize = u64::BITS as usize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Awaits {
    Turn,
    Stage,
    Wire,
}

#[derive(Default)]
pub(super) struct Visits {
    due: Slots,
    staged: Slots,
    visiting: Slots,
    ready: u64,
}

impl Visits {
    pub(super) fn grow(&mut self, slots: usize) {
        for set in [&mut self.due, &mut self.staged, &mut self.visiting] {
            set.grow(slots);
        }
    }

    pub(super) fn wake(&mut self, slot: usize) {
        self.due.insert(slot);
    }

    pub(super) fn park(&mut self, slot: usize, awaits: Awaits) {
        self.staged.remove(slot);
        match awaits {
            Awaits::Turn => self.due.insert(slot),
            Awaits::Stage => self.staged.insert(slot),
            Awaits::Wire => {}
        }
    }

    pub(super) fn forget(&mut self, slot: usize) {
        self.due.remove(slot);
        self.staged.remove(slot);
    }

    pub(super) fn staged_through(&mut self, ready: u64) {
        if ready != self.ready {
            self.ready = ready;
            self.due.absorb(&mut self.staged);
        }
    }

    pub(super) fn lone(&self) -> bool {
        match (self.due.len, self.staged.len) {
            (1, 0) | (0, 1) => true,
            (1, 1) => self.due.first() == self.staged.first(),
            _ => false,
        }
    }

    pub(super) fn take(&mut self) -> Option<Slots> {
        match self.due.is_empty() {
            true => None,
            false => Some(mem::replace(&mut self.due, mem::take(&mut self.visiting))),
        }
    }

    pub(super) fn visited(&mut self, mut slots: Slots) {
        slots.clear();
        self.visiting = slots;
    }

    #[cfg(test)]
    pub(super) fn due(&self) -> usize {
        self.due.len
    }
}

#[derive(Default)]
pub(super) struct Slots {
    words: Vec<u64>,
    len: usize,
}

impl Slots {
    pub(super) fn rotated(&self, from: usize) -> Rotated<'_> {
        match from / BITS < self.words.len() {
            true => Rotated::from_start(&self.words, from / BITS, from % BITS),
            false => Rotated::from_start(&self.words, 0, 0),
        }
    }

    fn grow(&mut self, slots: usize) {
        let words = slots.div_ceil(BITS);
        if words > self.words.len() {
            self.words.resize(words, 0);
        }
    }

    fn insert(&mut self, slot: usize) {
        let (word, bit) = place(slot);
        if self.words[word] & bit == 0 {
            self.words[word] |= bit;
            self.len += 1;
        }
    }

    fn remove(&mut self, slot: usize) {
        let (word, bit) = place(slot);
        if self.words[word] & bit != 0 {
            self.words[word] &= !bit;
            self.len -= 1;
        }
    }

    fn absorb(&mut self, other: &mut Self) {
        if other.is_empty() {
            return;
        }
        for (word, theirs) in self.words.iter_mut().zip(other.words.iter_mut()) {
            self.len += (*theirs & !*word).count_ones() as usize;
            *word |= mem::take(theirs);
        }
        other.len = 0;
    }

    fn first(&self) -> Option<usize> {
        let word = self.words.iter().position(|word| *word != 0)?;
        Some(word * BITS + self.words[word].trailing_zeros() as usize)
    }

    fn clear(&mut self) {
        self.words.fill(0);
        self.len = 0;
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }
}

pub(super) struct Rotated<'a> {
    words: &'a [u64],
    start: usize,
    next: usize,
    left: usize,
    bits: u64,
    base: usize,
    tail: u64,
}

impl<'a> Rotated<'a> {
    fn from_start(words: &'a [u64], start: usize, bit: usize) -> Self {
        let first = words.get(start).copied().unwrap_or_default();
        let below = (1 << bit) - 1;
        Self {
            words,
            start,
            next: start + 1,
            left: words.len().saturating_sub(1),
            bits: first & !below,
            base: start * BITS,
            tail: first & below,
        }
    }

    fn load(&mut self, word: usize, bits: u64) {
        self.bits = bits;
        self.base = word * BITS;
    }
}

impl Iterator for Rotated<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        loop {
            if self.bits != 0 {
                let bit = self.bits.trailing_zeros() as usize;
                self.bits &= self.bits - 1;
                return Some(self.base + bit);
            }
            if self.left > 0 {
                let word = self.next % self.words.len();
                self.next += 1;
                self.left -= 1;
                self.load(word, self.words[word]);
            } else if self.tail != 0 {
                let tail = mem::take(&mut self.tail);
                self.load(self.start, tail);
            } else {
                return None;
            }
        }
    }
}

fn place(slot: usize) -> (usize, u64) {
    (slot / BITS, 1 << (slot % BITS))
}
