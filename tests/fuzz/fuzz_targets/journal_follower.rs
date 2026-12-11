#![no_main]

use {
    hydrant::journal::{
        Copied, Follower, Next,
        fuzzing::{Image, LARGE_LEN, Shape, fill},
    },
    libfuzzer_sys::fuzz_target,
};

const WORD: usize = 8;
const MOST_NEXTS: u8 = 16;
const COPY_LIMIT: usize = 2 * LARGE_LEN;
const FROM_HEAD: u8 = 0;
const FROM_ZERO: u8 = 1;

thread_local! {
    static IMAGES: [Image; 4] = Shape::ALL.map(Image::written);
}

struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let (first, rest) = self.0.split_first().unwrap_or((&0, &[]));
        self.0 = rest;
        *first
    }

    fn word(&mut self) -> u64 {
        let mut word = [0; WORD];
        let (taken, rest) = self.0.split_at(WORD.min(self.0.len()));
        word[..taken.len()].copy_from_slice(taken);
        self.0 = rest;
        u64::from_le_bytes(word)
    }

    fn short(&mut self) -> usize {
        usize::from(self.byte()) | usize::from(self.byte()) << 8
    }
}

struct Run<'i> {
    image: &'i Image,
    follower: Option<Follower<u64, Image>>,
    copied: Vec<u8>,
    pristine: bool,
}

impl Run<'_> {
    fn patch(&mut self, input: &mut Input, after: Option<u32>) {
        let (area, offset) = (usize::from(input.byte()), input.short());
        let len = usize::from(input.byte()) % WORD + 1;
        let value = input.word().to_le_bytes();
        self.pristine = false;
        match after {
            None => self.image.patch(area, offset, &value[..len]),
            Some(after) => self.image.patch_after(after, area, offset, &value[..len]),
        }
    }

    fn attach(&mut self, input: &mut Input) {
        let cursor = match input.byte() {
            FROM_HEAD => None,
            FROM_ZERO => Some(0),
            _ => {
                self.pristine = false;
                Some(input.word())
            }
        };
        let attached = self.image.follow(cursor);
        assert!(
            attached.is_ok() || !self.pristine,
            "a journal nobody corrupted is attachable"
        );
        self.follower = attached.ok();
    }

    fn next(&mut self) {
        let Some(follower) = &mut self.follower else {
            return;
        };
        let (id, seq, len) = match follower.next() {
            Next::Event(event) => (*event.meta, event.seq, event.len),
            Next::Gone => {
                assert!(!self.pristine, "a journal nobody corrupted is never gone");
                return;
            }
            Next::Gap { .. } | Next::Idle | Next::Lapped { .. } | Next::Ended(_) => return,
        };
        assert_eq!(follower.held_seq(), Some(seq));
        let taken = len.min(COPY_LIMIT);
        for range in [0..taken, len - taken..len] {
            match follower.copy_into(range, &mut self.copied) {
                Copied::Whole => {
                    assert_eq!(self.copied.len(), taken);
                    let intact = self.copied.iter().all(|byte| *byte == fill(id));
                    assert!(intact || !self.pristine, "a payload differs from its fill");
                }
                Copied::Lapped => assert!(!self.pristine, "nothing laps a journal at rest"),
                Copied::Refused => assert!(!self.pristine, "a range of the payload was refused"),
            }
        }
        assert_eq!(
            follower.copy(len..len + 1, &mut [0]),
            Copied::Refused,
            "a range past the payload was copied"
        );
    }

    fn seek(&mut self, input: &mut Input) {
        let position = input.word();
        if let Some(follower) = &mut self.follower {
            let _ = follower.seek(position);
        }
    }

    fn copy(&mut self, input: &mut Input) {
        let (start, len) = (input.short(), input.short() % COPY_LIMIT);
        let Some(follower) = &mut self.follower else {
            return;
        };
        self.copied.resize(len, 0);
        let copied = follower.copy(start..start + len, &mut self.copied);
        assert!(
            follower.held_seq().is_some() || copied == Copied::Refused,
            "a copy without an event was served"
        );
    }

    fn rest(&mut self) {
        if let Some(follower) = &mut self.follower {
            let _ = follower.park();
            assert!(follower.largest_payload() <= u32::MAX as usize);
        }
    }
}

fn run(image: &Image, mut input: Input) {
    let mut run = Run {
        image,
        follower: None,
        copied: Vec::new(),
        pristine: true,
    };
    while !input.0.is_empty() {
        match input.byte() % 7 {
            0 => run.patch(&mut input, None),
            1 => {
                let after = u32::from(input.byte());
                run.patch(&mut input, Some(after));
            }
            2 => run.attach(&mut input),
            3 => (0..=input.byte() % MOST_NEXTS).for_each(|_| run.next()),
            4 => run.seek(&mut input),
            5 => run.copy(&mut input),
            _ => run.rest(),
        }
    }
    image.restore();
}

fuzz_target!(|bytes: &[u8]| {
    let mut input = Input(bytes);
    let shape = usize::from(input.byte()) % Shape::ALL.len();
    IMAGES.with(|images| run(&images[shape], input));
});
