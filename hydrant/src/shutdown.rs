//! A stop request, set once and read by the threads that poll it.

use std::{
    io,
    process::exit,
    sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError},
    thread,
    time::Instant,
};

const SIGNALS: [libc::c_int; 2] = [libc::SIGINT, libc::SIGTERM];
const SECOND_SIGNAL_STATUS: i32 = 1;

enum Request {
    First,
    Repeated,
}

type Hook = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Shared {
    requested_at: OnceLock<Instant>,
    hooks: Mutex<Vec<Hook>>,
}

impl Shared {
    fn hooks(&self) -> MutexGuard<'_, Vec<Hook>> {
        self.hooks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn request(&self) -> Request {
        if self.requested_at.set(Instant::now()).is_err() {
            return Request::Repeated;
        }
        let hooks = std::mem::take(&mut *self.hooks());
        hooks.into_iter().for_each(|hook| hook());
        Request::First
    }

    fn on_request(&self, hook: Hook) {
        let mut hooks = self.hooks();
        if self.requested_at.get().is_none() {
            hooks.push(hook);
            return;
        }
        drop(hooks);
        hook();
    }
}

static PROCESS: LazyLock<Arc<Shared>> = LazyLock::new(Arc::default);

/// A flag that is requested once and never cleared, with the time of the request and hooks that run on it. Clones share the flag.
#[derive(Clone)]
pub struct ShutdownSignal {
    shared: Arc<Shared>,
}

/// The handle that requests a signal made by [`ShutdownSignal::manual`].
#[derive(Clone)]
pub struct Trigger(ShutdownSignal);

impl Trigger {
    /// Requests the signal and runs its hooks on the calling thread. Later calls do nothing.
    pub fn request(&self) {
        self.0.shared.request();
    }
}

impl ShutdownSignal {
    /// The signal of the whole process, which [`Signals`] requests on `SIGINT` and `SIGTERM`. Every call returns the same flag.
    pub fn process() -> Self {
        Self {
            shared: Arc::clone(&PROCESS),
        }
    }

    /// A signal of its own, requested only through the trigger returned with it.
    pub fn manual() -> (Self, Trigger) {
        let signal = Self {
            shared: Arc::default(),
        };
        (signal.clone(), Trigger(signal))
    }

    /// Whether the signal was requested. One atomic load.
    pub fn requested(&self) -> bool {
        self.shared.requested_at.get().is_some()
    }

    /// When the signal was first requested.
    pub fn requested_at(&self) -> Option<Instant> {
        self.shared.requested_at.get().copied()
    }

    /// Runs `hook` once, on the thread that requests the signal, or at once on the calling thread if the signal was already requested. A hook must not block: a signal handler thread or a caller of [`Trigger::request`] waits for it.
    pub fn on_request(&self, hook: impl FnOnce() + Send + 'static) {
        self.shared.on_request(Box::new(hook));
    }

    /// A receiver that resolves when the signal is requested, for a task to await.
    #[cfg(feature = "tokio")]
    pub fn notified(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (notify, notified) = tokio::sync::oneshot::channel();
        self.on_request(move || {
            let _ = notify.send(());
        });
        notified
    }
}

/// The thread that turns `SIGINT` and `SIGTERM` into a request of the process signal.
pub struct Signals {
    signal: ShutdownSignal,
}

fn signal_set() -> libc::sigset_t {
    // SAFETY: an all-zero sigset_t is a valid argument to sigemptyset, which then initialises it
    let mut set: libc::sigset_t = unsafe { std::mem::zeroed() };
    // SAFETY: `set` is a live sigset_t and every signal number is valid
    unsafe {
        libc::sigemptyset(&mut set);
        SIGNALS.iter().for_each(|signal| {
            libc::sigaddset(&mut set, *signal);
        });
    }
    set
}

fn block_in_this_thread() -> io::Result<()> {
    let set = signal_set();
    // SAFETY: `set` is initialised and a null old-set pointer is allowed
    match unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()) } {
        0 => Ok(()),
        code => Err(io::Error::from_raw_os_error(code)),
    }
}

fn await_signals(shared: &Shared) {
    let set = signal_set();
    loop {
        let mut received: libc::c_int = 0;
        // SAFETY: `set` is initialised and `received` is a live c_int the kernel fills in
        if unsafe { libc::sigwait(&set, &mut received) } != 0 {
            return;
        }
        if let Request::Repeated = shared.request() {
            exit(SECOND_SIGNAL_STATUS);
        }
    }
}

impl Signals {
    // threads spawned after this call inherit the blocked mask, so only the signals thread ever sees SIGINT and SIGTERM
    /// Blocks `SIGINT` and `SIGTERM` in the calling thread and spawns a thread named `hydrant-signals` that waits for them. Call it before any other thread is spawned: a thread spawned earlier keeps the signals unblocked and may take them with their default action.
    ///
    /// The first signal requests [`ShutdownSignal::process`]. A second one ends the process with status 1, for a shutdown that hangs.
    ///
    /// # Errors
    ///
    /// The error of `pthread_sigmask` or of spawning the thread.
    pub fn spawn() -> io::Result<Self> {
        block_in_this_thread()?;
        let signal = ShutdownSignal::process();
        let shared = Arc::clone(&signal.shared);
        thread::Builder::new()
            .name("hydrant-signals".into())
            .spawn(move || await_signals(&shared))?;
        Ok(Self { signal })
    }

    /// The process signal, as [`ShutdownSignal::process`] returns it.
    pub fn signal(&self) -> ShutdownSignal {
        self.signal.clone()
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::sync::atomic::{AtomicUsize, Ordering::Relaxed},
    };

    fn counting(signal: &ShutdownSignal) -> Arc<AtomicUsize> {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        signal.on_request(move || {
            counted.fetch_add(1, Relaxed);
        });
        calls
    }

    #[test]
    fn the_first_request_drains_runs_each_hook_once_and_records_when() {
        let (signal, trigger) = ShutdownSignal::manual();
        let calls = counting(&signal);
        assert_eq!((signal.requested(), signal.requested_at()), (false, None));

        trigger.request();
        trigger.request();

        assert!(signal.requested());
        assert!(signal.requested_at().is_some());
        assert_eq!(calls.load(Relaxed), 1);
    }

    #[test]
    fn a_hook_registered_after_the_request_runs_at_once() {
        let (signal, trigger) = ShutdownSignal::manual();
        trigger.request();

        let calls = counting(&signal);

        assert_eq!(calls.load(Relaxed), 1);
    }

    #[test]
    fn a_repeated_request_is_reported_as_repeated() {
        let (signal, _) = ShutdownSignal::manual();

        assert!(matches!(signal.shared.request(), Request::First));
        assert!(matches!(signal.shared.request(), Request::Repeated));
    }

    #[test]
    fn manual_signals_are_independent_of_each_other() {
        let ((first, trigger), (second, _)) = (ShutdownSignal::manual(), ShutdownSignal::manual());

        trigger.request();

        assert!(first.requested());
        assert!(!second.requested());
    }
}
