#[cfg(target_os = "linux")]
use {
    super::Stream,
    agave_event_system::EventSystem,
    std::{
        path::Path,
        process::{Child, Command},
    },
};
use {
    super::{Assembled, Publishable, RingDirs, SweepClock},
    crate::journal::{FrameMut, Writer, open_tiny},
    agave_event_system::{
        StreamConfig, event,
        stream_name::StreamName,
        wincode::{SchemaRead, SchemaWrite},
    },
    std::{
        cell::RefCell,
        fs,
        path::PathBuf,
        sync::{PoisonError, RwLock},
    },
};

pub const TOY_CONFIG: StreamConfig = StreamConfig {
    capacity: 64,
    publisher_slots: 8,
    subscriber_slots: 1,
};

pub const TOY_SEGMENT: usize = 4096;
const TOY_POOL: usize = 8;

thread_local! {
    static WRITER: RefCell<Writer<ToyMeta>> =
        RefCell::new(open_tiny::<ToyMeta>(TOY_SEGMENT, TOY_POOL, 1).writer);
}

pub fn with_writer<R>(write: impl FnOnce(&mut Writer<ToyMeta>) -> R) -> R {
    WRITER.with_borrow_mut(write)
}

static FORKS: RwLock<()> = RwLock::new(());

#[cfg(target_os = "linux")]
pub fn spawn(command: &mut Command) -> Child {
    let _forking = FORKS.read().unwrap_or_else(PoisonError::into_inner);
    command.spawn().unwrap()
}

pub fn without_forks<T>(observe: impl FnOnce() -> T) -> T {
    let _quiet = FORKS.write().unwrap_or_else(PoisonError::into_inner);
    observe()
}

pub struct ScratchDir {
    pub path: PathBuf,
}

impl ScratchDir {
    pub fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("hydrant-{name}-{}", std::process::id()));
        let scratch = Self { path };
        scratch.remove();
        fs::create_dir_all(&scratch.path).unwrap();
        scratch
    }

    fn remove(&self) {
        let _ = fs::remove_dir_all(&self.path);
        let _ = fs::remove_dir_all(RingDirs::from(&self.path).state());
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        self.remove();
    }
}

#[cfg(target_os = "linux")]
pub fn enabled_system(events: &Path) -> EventSystem {
    let system = EventSystem::new(events).unwrap();
    system.set_stream_policy("on".parse().unwrap());
    system
}

#[cfg(target_os = "linux")]
pub fn toy_stream(events: &Path) -> (EventSystem, Stream<Toy>) {
    let system = enabled_system(events);
    let stream = Stream::create(&system, TOY_CONFIG).unwrap();
    (system, stream)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ToyHeader {
    pub key: u8,
    pub version: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ToyMeta {
    pub key: u8,
    pub version: u32,
}

#[derive(SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
pub struct ToyWire {
    key: u8,
    version: u32,
}

macro_rules! toy_event {
    ($name:ident, $stream:literal, $max_payload:expr) => {
        #[event(max_serialized_size = 128)]
        pub struct $name {
            pub key: u8,
            pub version: u32,
            pub lane_nonce: u32,
            pub lane_seq: u64,
            pub lane_horizon: u64,
            pub stamp: u64,
            pub index: u32,
            pub count: u32,
            pub data: Vec<u8>,
        }

        impl Publishable for $name {
            type Header = ToyHeader;
            type Wire = ToyWire;
            const STREAM: StreamName = agave_event_system::stream_name!($stream);
            const MAX_PAYLOAD: usize = $max_payload;

            fn wire(header: &ToyHeader) -> ToyWire {
                ToyWire {
                    key: header.key,
                    version: header.version,
                }
            }

            fn position(header: &ToyHeader) -> u64 {
                u64::from(header.version)
            }
        }

        impl Assembled for $name {
            type Meta = ToyMeta;

            fn unwire(wire: ToyWire, _published_at_ns: u64) -> ToyHeader {
                ToyHeader {
                    key: wire.key,
                    version: wire.version,
                }
            }

            fn seal(header: &ToyHeader, _frame: &mut FrameMut<'_>, _clock: &SweepClock) -> ToyMeta {
                ToyMeta {
                    key: header.key,
                    version: header.version,
                }
            }

            fn precedes(earlier: &ToyHeader, later: &ToyHeader) -> bool {
                earlier.key == later.key && earlier.version < later.version
            }
        }
    };
}

pub const TOY_MAX_PAYLOAD: usize = 10 << 20;
pub const SMALL_TOY_MAX_PAYLOAD: usize = 128;
pub const HUGE_TOY_MAX_PAYLOAD: usize = 11 << 20;

toy_event!(Toy, "toy.stream", TOY_MAX_PAYLOAD);
toy_event!(SmallToy, "small-toy.stream", SMALL_TOY_MAX_PAYLOAD);
toy_event!(HugeToy, "huge-toy.stream", HUGE_TOY_MAX_PAYLOAD);

pub const NOTE_MAX_PAYLOAD: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
pub struct Note {
    pub id: u64,
    pub lane: u8,
}

impl crate::Event for Note {
    const STREAM: &str = "toy.notes";
    const MAX_PAYLOAD: usize = NOTE_MAX_PAYLOAD;

    fn position(&self) -> u64 {
        self.id
    }
}
