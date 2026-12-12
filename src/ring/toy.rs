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
    crate::journal::{FrameMut, Opened, Writer, open_tiny},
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

/// A journal of a few small segments for wide toys, so that a short run fills it and evicts.
pub fn open_wide() -> Opened<WideMeta> {
    open_tiny(TOY_SEGMENT, TOY_POOL, 1)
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

macro_rules! toy_shape {
    ($header:ident, $meta:ident, $wire:ident, $version:ty) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub struct $header {
            pub key: u8,
            pub version: $version,
        }

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub struct $meta {
            pub key: u8,
            pub version: $version,
        }

        #[derive(SchemaRead, SchemaWrite)]
        #[wincode(crate = "agave_event_system::wincode")]
        pub struct $wire {
            key: u8,
            version: $version,
        }
    };
}

toy_shape!(ToyHeader, ToyMeta, ToyWire, u32);
// the position of an account update is a slot, a full word: the wide toy reaches the journal's arithmetic next to the largest position, which a `u32` version cannot
toy_shape!(WideHeader, WideMeta, WideWire, u64);

macro_rules! toy_event {
    ($name:ident, $stream:literal, $max_payload:expr) => {
        toy_event!(
            $name,
            ToyHeader,
            ToyMeta,
            ToyWire,
            u32,
            $stream,
            $max_payload
        );
    };
    ($name:ident, $header:ident, $meta:ident, $wire:ident, $version:ty, $stream:literal, $max_payload:expr) => {
        #[event(max_serialized_size = 128)]
        pub struct $name {
            pub key: u8,
            pub version: $version,
            pub lane_nonce: u32,
            pub lane_seq: u64,
            pub lane_horizon: u64,
            pub stamp: u64,
            pub index: u32,
            pub count: u32,
            pub data: Vec<u8>,
        }

        impl Publishable for $name {
            type Header = $header;
            type Wire = $wire;
            const STREAM: StreamName = agave_event_system::stream_name!($stream);
            const MAX_PAYLOAD: usize = $max_payload;

            fn wire(header: &$header) -> $wire {
                $wire {
                    key: header.key,
                    version: header.version,
                }
            }

            #[allow(
                clippy::useless_conversion,
                reason = "the wide toy's version is already a `u64`"
            )]
            fn position(header: &$header) -> u64 {
                u64::from(header.version)
            }
        }

        impl Assembled for $name {
            type Meta = $meta;

            fn unwire(wire: $wire) -> $header {
                $header {
                    key: wire.key,
                    version: wire.version,
                }
            }

            fn seal(
                header: &$header,
                _published_at_ns: u64,
                _frame: &mut FrameMut<'_>,
                _clock: &SweepClock,
            ) -> $meta {
                $meta {
                    key: header.key,
                    version: header.version,
                }
            }

            fn precedes(earlier: &$header, later: &$header) -> bool {
                earlier.key == later.key && earlier.version < later.version
            }
        }
    };
}

pub const TOY_MAX_PAYLOAD: usize = 10 << 20;
pub const SMALL_TOY_MAX_PAYLOAD: usize = 128;
pub const HUGE_TOY_MAX_PAYLOAD: usize = 11 << 20;
pub const WIDE_TOY_MAX_PAYLOAD: usize = 1 << 10;

toy_event!(Toy, "toy.stream", TOY_MAX_PAYLOAD);
toy_event!(SmallToy, "small-toy.stream", SMALL_TOY_MAX_PAYLOAD);
toy_event!(HugeToy, "huge-toy.stream", HUGE_TOY_MAX_PAYLOAD);
toy_event!(
    WideToy,
    WideHeader,
    WideMeta,
    WideWire,
    u64,
    "wide-toy.stream",
    WIDE_TOY_MAX_PAYLOAD
);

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
