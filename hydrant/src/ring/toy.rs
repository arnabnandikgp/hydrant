//! Toy events, a toy stream and scratch directories for the crate's tests and fuzz targets. It is built only for tests and with the `fuzzing` feature and is no part of the library's interface.
//!

#[cfg(target_os = "linux")]
use {
    super::Stream,
    agave_event_system::EventSystem,
    std::{
        io::{self, Read},
        ops::DerefMut,
        os::fd::{AsRawFd, FromRawFd, OwnedFd},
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
        env, fs,
        ops::Deref,
        path::{Path, PathBuf},
        process,
        sync::{PoisonError, RwLock},
    },
};

/// The config of the toy stream: 64 cells, eight publisher slots and the one subscriber slot.
pub const TOY_CONFIG: StreamConfig = StreamConfig {
    capacity: 64,
    publisher_slots: 8,
    subscriber_slots: 1,
};

/// The segment size, in bytes, of the small journals the toys are written to.
pub const TOY_SEGMENT: usize = 4096;
const TOY_POOL: usize = 8;

thread_local! {
    static WRITER: RefCell<Writer<ToyMeta>> =
        RefCell::new(open_tiny::<ToyMeta>(TOY_SEGMENT, TOY_POOL, 1).writer);
}

/// Runs `write` with this thread's writer of a small journal of [`ToyMeta`] records.
pub fn with_writer<R>(write: impl FnOnce(&mut Writer<ToyMeta>) -> R) -> R {
    WRITER.with_borrow_mut(write)
}

/// A journal of a few small segments for wide toys, so that a short run fills it and evicts.
pub fn open_wide() -> Opened<WideMeta> {
    open_tiny(TOY_SEGMENT, TOY_POOL, 1)
}

static FORKS: RwLock<()> = RwLock::new(());

/// Spawns the command while no test is inside [`without_forks`], and returns once the child has closed every close-on-exec descriptor it inherited. The child is killed and reaped when the value drops, so a test that fails leaves no process behind to write into its directories.
///
/// `Command::spawn` returns as soon as the child's exec is past the point of no return, which the kernel reports before it closes the child's close-on-exec descriptors, so a child could still hold a lock this process opened after the spawn returned. Every child forked while the spawn waits, by this test or another, holds the fence too, so none of them holds a descriptor of this process either once it returns.
///
/// # Panics
///
/// When the command cannot be spawned.
#[cfg(target_os = "linux")]
pub fn spawn(command: &mut Command) -> Spawned {
    let _forking = FORKS.read().unwrap_or_else(PoisonError::into_inner);
    let (mut fence, held) = exec_fence();
    let child = command.spawn().unwrap();
    drop(held);
    fence.read_to_end(&mut Vec::new()).unwrap();
    Spawned(child)
}

/// A child process that is killed and reaped when the value drops, unwinding included.
#[cfg(target_os = "linux")]
pub struct Spawned(Child);

#[cfg(target_os = "linux")]
impl Deref for Spawned {
    type Target = Child;

    fn deref(&self) -> &Child {
        &self.0
    }
}

#[cfg(target_os = "linux")]
impl DerefMut for Spawned {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

#[cfg(target_os = "linux")]
impl Drop for Spawned {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The descriptor the write end of an exec fence is moved to: above every descriptor a test opens, and below the smallest limit on open descriptors a test runs under.
#[cfg(target_os = "linux")]
const FENCE: libc::c_int = 1000;

/// A pipe whose write end is close-on-exec and numbered [`FENCE`] or above, so the read end sees the end of the stream only once every process forked while the write end was open has closed every close-on-exec descriptor numbered below it: the kernel closes them in ascending order at the exec.
#[cfg(target_os = "linux")]
fn exec_fence() -> (io::PipeReader, OwnedFd) {
    let (fence, low) = io::pipe().unwrap();
    // SAFETY: `low` is an open descriptor this function owns, and fcntl only duplicates it
    let high = unsafe { libc::fcntl(low.as_raw_fd(), libc::F_DUPFD_CLOEXEC, FENCE) };
    assert!(high >= FENCE, "{}", io::Error::last_os_error());
    // SAFETY: fcntl returned a new open descriptor that nothing else owns
    (fence, unsafe { OwnedFd::from_raw_fd(high) })
}

/// Runs `observe` while no test spawns a process through `spawn`, so that no child inherits the descriptors it opens.
pub fn without_forks<T>(observe: impl FnOnce() -> T) -> T {
    let _quiet = FORKS.write().unwrap_or_else(PoisonError::into_inner);
    observe()
}

/// A path under the system's temporary directory, named after `name` and this process, at which nothing is left once the value drops, whether the test passed or is unwinding from a panic.
pub struct TempPath(PathBuf);

impl TempPath {
    /// The path, cleared of whatever an earlier run left at it. Nothing is created there.
    pub fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("hydrant-{name}-{}", process::id()));
        remove(&path);
        Self(path)
    }
}

impl Deref for TempPath {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for TempPath {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        remove(&self.0);
    }
}

/// Removes what is at `path`: a directory with everything under it, or a file, link or socket.
pub fn remove(path: &Path) {
    let _ = fs::remove_dir_all(path).or_else(|_| fs::remove_file(path));
}

/// A directory under the system's temporary directory, removed with its ring state directory when the value drops, unwinding included.
pub struct ScratchDir {
    /// The path of the directory, which exists.
    pub path: PathBuf,
}

impl ScratchDir {
    /// An empty directory named after `name` and this process.
    ///
    /// # Panics
    ///
    /// When the directory cannot be created.
    pub fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("hydrant-{name}-{}", process::id()));
        let scratch = Self { path };
        scratch.remove();
        fs::create_dir_all(&scratch.path).unwrap();
        scratch
    }

    fn remove(&self) {
        remove(&self.path);
        remove(RingDirs::from(&self.path).state());
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        self.remove();
    }
}

/// An event system in `events` whose policy enables every stream.
///
/// # Panics
///
/// When the event system cannot be opened.
#[cfg(target_os = "linux")]
pub fn enabled_system(events: &Path) -> EventSystem {
    let system = EventSystem::new(events).unwrap();
    system.set_stream_policy("on".parse().unwrap());
    system
}

/// An event system in `events` and the stream of [`Toy`] in it, created with [`TOY_CONFIG`].
///
/// # Panics
///
/// When either cannot be created.
#[cfg(target_os = "linux")]
pub fn toy_stream(events: &Path) -> (EventSystem, Stream<Toy>) {
    let system = enabled_system(events);
    let stream = Stream::create(&system, TOY_CONFIG).unwrap();
    (system, stream)
}

macro_rules! toy_shape {
    ($header:ident, $meta:ident, $wire:ident, $version:ty) => {
        /// The header of a toy update: a key and a version, which is also its position.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub struct $header {
            /// The key. Updates of one key are ordered by version.
            pub key: u8,
            /// The version, and the position of the update.
            pub version: $version,
        }

        /// The metadata a toy update is stored with: its header.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub struct $meta {
            /// The key of the update.
            pub key: u8,
            /// The version of the update.
            pub version: $version,
        }

        /// The header of a toy update as each cell carries it.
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
        /// A toy event in the cell layout the reader expects: the header's fields, the origin, the stamp, the place of the cell in its update, and the data.
        #[event(max_serialized_size = 128)]
        pub struct $name {
            /// The key of the update.
            pub key: u8,
            /// The version of the update.
            pub version: $version,
            /// The nonce of the lane that published the update.
            pub lane_nonce: u32,
            /// The number of the publish on its lane.
            pub lane_seq: u64,
            /// The highest position the lane has published.
            pub lane_horizon: u64,
            /// When the update was published, in nanoseconds of the monotonic clock.
            pub stamp: u64,
            /// The place of the cell in its update, from 0.
            pub index: u32,
            /// How many cells the update has.
            pub count: u32,
            /// The data this cell carries.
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

/// The largest payload of a [`Toy`], in bytes.
pub const TOY_MAX_PAYLOAD: usize = 10 << 20;
/// The largest payload of a [`SmallToy`], in bytes.
pub const SMALL_TOY_MAX_PAYLOAD: usize = 128;
/// The largest payload of a [`HugeToy`], in bytes.
pub const HUGE_TOY_MAX_PAYLOAD: usize = 11 << 20;
/// The largest payload of a [`WideToy`], in bytes.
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

/// The largest payload of a [`Note`], in bytes.
pub const NOTE_MAX_PAYLOAD: usize = 64;

/// A small [`Event`](crate::Event) for the tests of the publisher and the receiver.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
pub struct Note {
    /// The identifier of the note, and its position.
    pub id: u64,
    /// The lane the test published the note on.
    pub lane: u8,
}

impl crate::Event for Note {
    const STREAM: &str = "toy.notes";
    const MAX_PAYLOAD: usize = NOTE_MAX_PAYLOAD;

    fn position(&self) -> u64 {
        self.id
    }
}
