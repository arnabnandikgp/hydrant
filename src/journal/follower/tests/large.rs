use {
    super::{Id, Rig, SMALL},
    crate::journal::follower::{
        Copied, Follower, Next, Parked,
        geometry::{FILE_LEN_AT, HEAD_AT, LARGE_AT_AT, NUMBER_IN_HEAD, OCTAVES_AT},
        memory::Op,
        transport::{Spare, Transport, Width},
    },
    std::{cell::RefCell, io},
};

const LARGE_LEN: usize = 5000;
const LARGE_AREA: usize = 4 * LARGE_LEN;
const PAYLOAD_TAG_AT: usize = 16;
const PAYLOAD_LEN_AT: usize = 28;
const PAYLOAD_AT_AT: usize = 32;
const LARGE_TAG: u32 = 1;
const EVICTED: u64 = u64::MAX;

type Hook = Box<dyn FnMut(&mut Vec<u8>, Op)>;

struct Image {
    bytes: RefCell<Vec<u8>>,
    hook: RefCell<Option<Hook>>,
}

impl Image {
    fn of(rig: &Rig) -> Self {
        let memory = rig.memory();
        let len = word_of(&rig_header(&memory), FILE_LEN_AT) as usize;
        let mut bytes = vec![0; len];
        memory
            .copy(0, &mut Spare::of_initialised(&mut bytes))
            .unwrap();
        Self {
            bytes: RefCell::new(bytes),
            hook: RefCell::new(None),
        }
    }

    fn with_large_area(self) -> Self {
        {
            let mut bytes = self.bytes.borrow_mut();
            let end = bytes.len() as u64;
            put_whole(&mut bytes, LARGE_AT_AT, end);
            put_half(&mut bytes, OCTAVES_AT, 1);
            put_whole(&mut bytes, FILE_LEN_AT, end + LARGE_AREA as u64);
            bytes.resize(end as usize + LARGE_AREA, 0);
            let large = end as usize;
            bytes[large..large + LARGE_LEN].fill(0xAB);
        }
        self
    }

    fn after_each(&self, hook: impl FnMut(&mut Vec<u8>, Op) + 'static) {
        *self.hook.borrow_mut() = Some(Box::new(hook));
    }

    fn done(&self, op: Op) {
        if let Some(hook) = self.hook.borrow_mut().as_mut() {
            hook(&mut self.bytes.borrow_mut(), op);
        }
    }
}

fn rig_header(memory: &impl Transport) -> Vec<u8> {
    let mut header = vec![0; 0x100];
    memory
        .copy(0, &mut Spare::of_initialised(&mut header))
        .unwrap();
    header
}

fn word_of(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn put_whole(bytes: &mut [u8], at: usize, value: u64) {
    bytes[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

fn put_half(bytes: &mut [u8], at: usize, value: u32) {
    bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

impl Transport for Image {
    fn load(&self, at: usize, width: Width) -> u64 {
        let bytes = self.bytes.borrow();
        let value = match width {
            Width::Half => u64::from(u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())),
            Width::Whole => word_of(&bytes, at),
        };
        drop(bytes);
        self.done(Op::Load(at));
        value
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        let at = at as usize;
        let len = out.remaining();
        let source = self.bytes.borrow()[at..at + len].as_ptr();
        // SAFETY: the range was sliced from the image above, and the image is not touched until the copy ends
        unsafe { std::ptr::copy_nonoverlapping(source, out.next_write(), len) };
        // SAFETY: the copy wrote `len` bytes, which is everything that remained
        unsafe { out.advance(len) };
        self.done(Op::Copy { at: at as u64, len });
        Ok(())
    }

    fn park(&self, _seen: u64) -> Parked {
        Parked::TimedOut
    }
}

struct Pointed {
    follower: Follower<Id, Image>,
    slot: usize,
}

fn pointing_at(rig: &Rig, image: Image, at: impl FnOnce(u64) -> u64) -> Pointed {
    let slot =
        rig.observer.journal.layout.table[0].load(std::sync::atomic::Ordering::Relaxed) as usize;
    let large = word_of(&image.bytes.borrow(), LARGE_AT_AT);
    let mut follower = Follower::over(image, 0).expect("an attachable image");
    follower.cursor = 0;
    let record = follower.geometry.segment_at(slot) as usize;
    let mut bytes = follower.transport.bytes.borrow_mut();
    put_half(&mut bytes, record + PAYLOAD_TAG_AT, LARGE_TAG);
    put_half(&mut bytes, record + PAYLOAD_LEN_AT, LARGE_LEN as u32);
    put_whole(&mut bytes, record + PAYLOAD_AT_AT, at(large));
    drop(bytes);
    Pointed { follower, slot }
}

fn rig_with_one_event() -> Rig {
    let rig = Rig::new();
    rig.put_many(1, SMALL);
    rig
}

fn first_event(follower: &mut Follower<Id, Image>) -> usize {
    match follower.next() {
        Next::Event(event) => event.len,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_large_payload_is_copied_from_the_large_area_in_whole_or_in_part() {
    let rig = rig_with_one_event();
    let image = Image::of(&rig).with_large_area();
    let Pointed { mut follower, .. } = pointing_at(&rig, image, |large| large);

    let len = first_event(&mut follower);
    let mut whole = vec![0; len];
    let mut part = [0; 7];

    assert_eq!(len, LARGE_LEN);
    assert_eq!(follower.copy(0..len, &mut whole), Copied::Whole);
    assert!(whole.iter().all(|byte| *byte == 0xAB));
    assert_eq!(follower.copy(100..107, &mut part), Copied::Whole);
    assert_eq!(part, [0xAB; 7]);
}

#[test]
fn a_large_range_outside_the_large_area_is_refused_and_nothing_is_read() {
    let places: [fn(u64) -> u64; 4] = [
        |_| 0,
        |large| large - 1,
        |large| large + LARGE_AREA as u64 - LARGE_LEN as u64 + 1,
        |_| u64::MAX - 10,
    ];
    for place in places {
        let rig = rig_with_one_event();
        let image = Image::of(&rig).with_large_area();
        let Pointed { mut follower, .. } = pointing_at(&rig, image, place);
        let len = first_event(&mut follower);
        let mut out = vec![0; len];

        assert_eq!(follower.copy(0..len, &mut out), Copied::Refused);
        assert!(out.iter().all(|byte| *byte == 0));
    }
}

#[test]
fn a_file_without_a_large_area_refuses_every_large_payload() {
    let rig = rig_with_one_event();
    let Pointed { mut follower, .. } = pointing_at(&rig, Image::of(&rig), |_| 0);
    let len = first_event(&mut follower);
    let mut out = vec![0; len];

    assert_eq!(follower.copy(0..len, &mut out), Copied::Refused);
}

#[test]
fn a_large_payload_whose_segment_is_recycled_after_the_copy_is_lapped() {
    let rig = rig_with_one_event();
    let image = Image::of(&rig).with_large_area();
    let Pointed { mut follower, slot } = pointing_at(&rig, image, |large| large);
    let len = first_event(&mut follower);
    let head = follower.geometry.head_of(slot) + NUMBER_IN_HEAD;
    follower.transport.after_each(move |bytes, op| {
        if matches!(op, Op::Copy { len: copied, .. } if copied == LARGE_LEN) {
            put_whole(bytes, head, EVICTED);
        }
    });
    let mut out = vec![0; len];

    assert_eq!(follower.copy(0..len, &mut out), Copied::Lapped);
}

#[test]
fn the_image_header_is_the_one_the_follower_validated() {
    let rig = rig_with_one_event();
    let image = Image::of(&rig).with_large_area();

    assert_eq!(image.load(HEAD_AT, Width::Whole), 1);
    assert!(Follower::<Id, _>::over(image, 0).is_ok());
}

mod without_sharing {
    use {
        super::super::{BIG, Id},
        crate::journal::{
            Opened, PIN_SLOTS, SweepStats,
            follower::{Copied, Follower, Next, memory::Memory},
            open_tiny,
        },
    };

    const SEGMENT: usize = 1 << 20;
    const POOL: usize = 8 + PIN_SLOTS;
    const LARGE: usize = 20 * 1024;

    #[test]
    fn a_large_update_of_an_unshared_journal_is_on_the_heap_so_its_payload_is_refused() {
        let Opened {
            mut writer,
            observer,
            ports: _ports,
        } = open_tiny::<Id>(SEGMENT, POOL, 1);
        let mut follower = Follower::<Id, _>::over(Memory::of(&observer), 0).unwrap();
        writer.put(&vec![7; LARGE], Id(0), 0);
        writer.put(&[8; BIG], Id(1), 1);
        writer.end_sweep(SweepStats::default());

        let next = follower.next();
        let Next::Event(event) = next else {
            panic!("{next:?}");
        };
        let len = event.len;
        let mut out = vec![0; len];

        assert_eq!(len, LARGE);
        assert_eq!(follower.copy(0..len, &mut out), Copied::Refused);
        assert!(matches!(follower.next(), Next::Event(event) if *event.meta == Id(1)));
    }
}

mod in_a_large_area {
    use {
        super::super::{BIG, Id, SMALL},
        crate::journal::{
            INLINE_RESERVATION_MAX, Opened, PIN_SLOTS, SweepStats,
            follower::{Copied, Follower, Next, memory::Memory},
            open_tiny_with_slots,
        },
        std::sync::atomic::Ordering::Relaxed,
    };

    const SEGMENT: usize = 1 << 20;
    const POOL: usize = 8 + PIN_SLOTS;
    const LARGEST_SLOT: usize = 64 << 10;
    const PAYLOAD_OFFSET_AT: usize = 24;
    const PAYLOAD_LEN_AT: usize = 28;

    fn journal() -> Opened<Id> {
        open_tiny_with_slots::<Id>(SEGMENT, POOL, LARGEST_SLOT, 1)
    }

    #[test]
    fn the_largest_payload_is_the_largest_slot_of_the_large_area_and_not_a_larger_segment() {
        let Opened {
            mut writer,
            observer,
            ports: _ports,
        } = journal();
        let mut follower = Follower::<Id, _>::over(Memory::of(&observer), 0).unwrap();
        writer.put(&vec![7; LARGEST_SLOT], Id(0), 0);
        writer.put(&[8; BIG], Id(1), 1);
        writer.end_sweep(SweepStats::default());
        let largest = follower.largest_payload();

        let next = follower.next();
        let Next::Event(event) = next else {
            panic!("{next:?}");
        };
        let len = event.len;
        let mut out = vec![0; len];

        assert_eq!(largest, LARGEST_SLOT);
        assert_eq!(len, LARGEST_SLOT);
        assert_eq!(follower.copy(0..len, &mut out), Copied::Whole);
        assert!(out.iter().all(|byte| *byte == 7));
    }

    #[test]
    fn an_inline_payload_longer_than_the_inline_reservation_is_refused_though_its_segment_holds_it()
    {
        let Opened {
            mut writer,
            observer,
            ports: _ports,
        } = journal();
        let mut follower = Follower::<Id, _>::over(Memory::of(&observer), 0).unwrap();
        writer.put(&[8; SMALL], Id(0), 0);
        writer.end_sweep(SweepStats::default());
        let layout = &observer.journal.layout;
        let record = follower
            .geometry
            .segment_at(layout.table[0].load(Relaxed) as usize) as usize;
        let poke = |at: usize, value: u32| {
            // SAFETY: the word lies in the first record of the region, aligned, and nothing else touches it during the test
            unsafe { layout.region.at(record + at).cast::<u32>().write(value) };
        };
        poke(PAYLOAD_OFFSET_AT, 0);
        poke(PAYLOAD_LEN_AT, INLINE_RESERVATION_MAX as u32 + 1);

        let next = follower.next();
        let Next::Event(event) = next else {
            panic!("{next:?}");
        };
        let len = event.len;
        let mut out = vec![0; len];

        assert_eq!(len, INLINE_RESERVATION_MAX + 1);
        assert_eq!(follower.copy(0..len, &mut out), Copied::Refused);
        assert!(out.iter().all(|byte| *byte == 0));
    }
}
