//! The streams open on one connection, tracked so that a stalled one can be reset.

use {
    hydrant::shard::Evict,
    std::{cell::Cell, rc::Rc},
    tokio::task::AbortHandle,
};

#[derive(Default)]
struct StalledTask {
    set: Cell<bool>,
    task: Cell<Option<AbortHandle>>,
}

impl Evict for StalledTask {
    fn evict(&self) {
        self.set.set(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Stalled(Rc<StalledTask>);

impl Stalled {
    pub(crate) fn is_set(&self) -> bool {
        self.0.set.get()
    }

    pub(crate) fn evictor(&self) -> Rc<dyn Evict> {
        self.0.clone()
    }
}

#[derive(Default)]
struct Opened {
    pending: Cell<Option<Stalled>>,
    #[cfg(target_os = "linux")]
    live: std::cell::RefCell<Vec<std::rc::Weak<StalledTask>>>,
}

/// The streams open on one connection. A clone shares them. Public for the workspace's own use: build one with `default()` for each connection and pass it to [`Served::new`](crate::http2::Served::new).
#[derive(Clone, Default)]
pub struct Streams(Rc<Opened>);

impl Streams {
    pub(crate) fn open(&self) -> Stalled {
        let stalled = Stalled::default();
        #[cfg(target_os = "linux")]
        self.track(&stalled);
        self.0.pending.set(Some(stalled.clone()));
        stalled
    }

    pub(crate) fn spawned(&self, task: AbortHandle) {
        if let Some(stalled) = self.0.pending.take() {
            stalled.0.task.set(Some(task));
        }
    }

    #[cfg(target_os = "linux")]
    fn track(&self, stalled: &Stalled) {
        let mut live = self.0.live.borrow_mut();
        live.retain(|task| task.strong_count() > 0);
        live.push(Rc::downgrade(&stalled.0));
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn evictors(&self) -> Vec<Rc<dyn Evict>> {
        let live = self.0.live.borrow();
        live.iter()
            .filter_map(std::rc::Weak::upgrade)
            .map(|task| task as Rc<dyn Evict>)
            .collect()
    }
}
