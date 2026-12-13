#![expect(
    dead_code,
    reason = "each test binary that includes this module uses only part of it"
)]

use {
    hydrant::journal::{Cause, Cursor, EventRef, KindRef, Port, Read, Writer},
    std::{
        cell::Cell,
        env, fs,
        ops::Deref,
        path::{Path, PathBuf},
        process,
    },
};
#[cfg(feature = "tokio")]
use {
    hydrant::shard::{Match, Router, SessionKey, Sink},
    std::rc::Rc,
};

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
fn remove(path: &Path) {
    let _ = fs::remove_dir_all(path).or_else(|_| fs::remove_file(path));
}

#[derive(Debug, Clone, Copy)]
pub struct Item {
    pub id: u64,
}

pub fn put(writer: &mut Writer<Item>, position: u64, id: u64, size: usize) {
    writer.put(&vec![id as u8; size], Item { id }, position);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Every(pub u64);

#[derive(Default)]
pub struct Counts {
    pub inserts: Cell<usize>,
    pub removes: Cell<usize>,
}

#[cfg(feature = "tokio")]
#[derive(Default)]
pub struct Everyone {
    keys: Vec<(SessionKey, Every)>,
    pub counts: Rc<Counts>,
}

#[cfg(feature = "tokio")]
impl Everyone {
    pub fn counting() -> (Self, Rc<Counts>) {
        let router = Self::default();
        let counts = Rc::clone(&router.counts);
        (router, counts)
    }
}

#[cfg(feature = "tokio")]
impl Router for Everyone {
    type Meta = Item;
    type Subscription = Every;

    fn insert(&mut self, key: SessionKey, subscription: &Every) {
        self.counts.inserts.set(self.counts.inserts.get() + 1);
        self.keys.push((key, *subscription));
    }

    fn remove(&mut self, key: SessionKey, _: &Every) {
        self.counts.removes.set(self.counts.removes.get() + 1);
        let routed = self.keys.len();
        self.keys.retain(|(held, _)| *held != key);
        assert_eq!(
            routed - self.keys.len(),
            1,
            "removed a key that was not routed exactly once"
        );
    }

    fn route(&mut self, event: EventRef<'_, Item>, matches: &mut Vec<Match>) {
        matches.extend(
            self.keys
                .iter()
                .filter(|(_, every)| event.meta.id.is_multiple_of(every.0))
                .map(|(key, _)| Match { key: *key, mask: 1 }),
        );
    }

    fn select(subscription: &Every, event: EventRef<'_, Item>) -> u64 {
        u64::from(event.meta.id.is_multiple_of(subscription.0))
    }
}

pub struct Recorder {
    pub seen: Vec<(u64, u64)>,
    pub limit: usize,
}

impl Recorder {
    pub fn unbounded() -> Self {
        Self::limited(usize::MAX)
    }

    pub fn limited(limit: usize) -> Self {
        Self {
            seen: Vec::new(),
            limit,
        }
    }

    pub fn ids(&self) -> Vec<u64> {
        self.seen.iter().map(|(id, _)| *id).collect()
    }
}

#[cfg(feature = "tokio")]
impl Sink<Everyone> for Recorder {
    fn is_full(&self) -> bool {
        self.seen.len() >= self.limit
    }

    fn record(&mut self, subscription: &Every, event: EventRef<'_, Item>, _: u64) {
        self.seen.push((event.meta.id, subscription.0));
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Shape {
    Event(u64),
    Gap { cause: Cause, resume: u64 },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Seen {
    pub seq: u64,
    pub horizon: u64,
    pub shape: Shape,
}

pub fn seen(read: Read<Item>) -> Seen {
    let Read::Record(record) = read else {
        panic!("expected a record, got {read:?}");
    };
    let shape = match record.kind() {
        KindRef::Event(EventRef { meta, .. }) => Shape::Event(meta.id),
        KindRef::Gap { cause, resume } => Shape::Gap { cause, resume },
    };
    Seen {
        seq: record.seq(),
        horizon: record.horizon(),
        shape,
    }
}

pub fn id_of(read: Read<Item>) -> u64 {
    match seen(read).shape {
        Shape::Event(id) => id,
        other => panic!("expected an event record, got {other:?}"),
    }
}

pub fn drain_ids(port: &mut Port<Item>, cursor: &mut Cursor) -> Vec<u64> {
    std::iter::from_fn(|| match port.read(cursor) {
        Read::Record(record) => match record.kind() {
            KindRef::Event(EventRef { meta, .. }) => Some(meta.id),
            KindRef::Gap { .. } => None,
        },
        _ => None,
    })
    .collect()
}
