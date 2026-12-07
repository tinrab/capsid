use std::{
    cell::{Cell, RefCell},
    ffi::c_void,
    sync::{Arc, Mutex, PoisonError},
    thread,
    time::Duration,
};

use rustix::time::{ClockId, clock_gettime};

// How often the watchdog asks a running isolate to check its CPU time.
const WATCH_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Breach {
    Cpu,
    Memory,
}

impl Breach {
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Self::Cpu => "the script exceeded its CPU limit",
            Self::Memory => "the script exceeded its memory limit",
        }
    }
}

// The isolate that runs on this thread, and what it may still use. V8 calls
// the limit callbacks on the thread that runs the isolate, so they find their
// isolate here instead of through a pointer.
thread_local! {
    static HANDLE: RefCell<Option<v8::IsolateHandle>> = const { RefCell::new(None) };
    static DEADLINE: Cell<Option<Duration>> = const { Cell::new(None) };
    static BREACH: Cell<Option<Breach>> = const { Cell::new(None) };
}

// CPU time this thread has used.
pub(crate) fn thread_cpu() -> Duration {
    let time = clock_gettime(ClockId::ThreadCPUTime);
    Duration::new(
        u64::try_from(time.tv_sec).unwrap_or_default(),
        u32::try_from(time.tv_nsec).unwrap_or_default(),
    )
}

fn terminate(breach: Breach) {
    BREACH.set(Some(breach));
    HANDLE.with_borrow(|handle| {
        if let Some(handle) = handle {
            handle.terminate_execution();
        }
    });
}

// V8 calls this as the heap nears its limit. The isolate is stopped and
// dropped; the raised limit only lets it unwind instead of aborting the
// process.
pub(crate) extern "C" fn near_heap_limit(
    _data: *mut c_void,
    current: usize,
    _initial: usize,
) -> usize {
    terminate(Breach::Memory);
    current.saturating_mul(2)
}

extern "C" fn check_cpu(_isolate: v8::UnsafeRawIsolatePtr, _data: *mut c_void) {
    if DEADLINE
        .get()
        .is_some_and(|deadline| thread_cpu() >= deadline)
    {
        terminate(Breach::Cpu);
    }
}

pub(crate) extern "C" fn deny_wasm(
    _context: v8::Local<v8::Context>,
    _source: v8::Local<v8::String>,
) -> bool {
    false
}

// Asks each executor's running isolate, every few milliseconds, to compare its
// thread's CPU time with the deadline of the current turn.
pub(crate) struct Watchdog {
    running: Mutex<Vec<Option<v8::IsolateHandle>>>,
}

impl Watchdog {
    pub(crate) fn start(executors: usize) -> Arc<Self> {
        let watchdog = Arc::new(Self {
            running: Mutex::new(vec![None; executors]),
        });
        let watching = Arc::clone(&watchdog);
        thread::Builder::new()
            .name("isolate watchdog".to_owned())
            .spawn(move || {
                loop {
                    thread::sleep(WATCH_INTERVAL);
                    let running = watching
                        .running
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    for handle in running.iter().flatten() {
                        handle.request_interrupt(check_cpu, std::ptr::null_mut());
                    }
                }
            })
            .ok();
        watchdog
    }

    // Starts a turn of JavaScript on executor `slot`, which may use `budget`
    // of this thread's CPU time.
    pub(crate) fn enter(
        &self,
        slot: usize,
        handle: v8::IsolateHandle,
        budget: Duration,
    ) -> Turn<'_> {
        let started = thread_cpu();
        DEADLINE.set(Some(started.saturating_add(budget)));
        BREACH.set(None);
        HANDLE.set(Some(handle.clone()));
        if let Some(entry) = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(slot)
        {
            *entry = Some(handle);
        }
        Turn {
            watchdog: self,
            slot,
            started,
        }
    }
}

pub(crate) struct Turn<'w> {
    watchdog: &'w Watchdog,
    slot: usize,
    started: Duration,
}

impl Turn<'_> {
    // The CPU time the turn used, and the limit it broke, if any.
    pub(crate) fn finish(self) -> (Duration, Option<Breach>) {
        (thread_cpu().saturating_sub(self.started), BREACH.get())
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self
            .watchdog
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(self.slot)
        {
            *entry = None;
        }

        DEADLINE.set(None);
        HANDLE.set(None);
    }
}
