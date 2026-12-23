use std::{
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    thread::{self, JoinHandle},
    time::Duration,
};

use capsid_attempt::lease::Leases;
use capsid_core::{ErrorReport, diagnostic, sync::lock, thread::JoinExt as _};
use capsid_error::Result;
use capsid_host::{StateRoot, boot_time};
use capsid_model::{AttemptId, ProcessIdentity};
use capsid_runtime::firecracker::{self, API_SOCKET, VmState};

// How often the supervisor looks at the lease that its worker renews.
const CHECK_INTERVAL: Duration = Duration::from_millis(500);

const MIN_CHECK_INTERVAL: Duration = Duration::from_millis(1);

// A VM that takes longer to stop is killed, since it must not run on.
const PAUSE_TIMEOUT: Duration = Duration::from_secs(2);

// The VM as the gate stops and starts it.
trait Vmm: Send + Sync {
    fn pause(&self, timeout: Option<Duration>) -> Result<()>;

    fn resume(&self) -> Result<()>;

    fn kill(&self) -> Result<()>;
}

// How long the attempt may run on, by what its worker last heard.
trait Lease: Send + Sync {
    fn left(&self) -> Result<Duration>;
}

struct Firecracker {
    api: PathBuf,

    // Unknown once the VMM has exited.
    process: Option<ProcessIdentity>,
}

impl Vmm for Firecracker {
    fn pause(&self, timeout: Option<Duration>) -> Result<()> {
        match timeout {
            Some(timeout) => firecracker::set_state_within(&self.api, VmState::Paused, timeout)?,
            None => firecracker::set_state(&self.api, VmState::Paused)?,
        }
        Ok(())
    }

    fn resume(&self) -> Result<()> {
        Ok(firecracker::set_state(&self.api, VmState::Resumed)?)
    }

    fn kill(&self) -> Result<()> {
        if let Some(process) = &self.process {
            capsid_host::terminate_process(process)?;
        }
        Ok(())
    }
}

struct LeaseFile {
    root: StateRoot,

    attempt: AttemptId,
}

impl Lease for LeaseFile {
    fn left(&self) -> Result<Duration> {
        let now = boot_time()?;
        Ok(Leases::load(&self.root)?
            .map_or(Duration::ZERO, |leases| leases.left(self.attempt, &now)))
    }
}

#[derive(Default)]
struct State {
    // A capture or a restore keeps the VM paused.
    held: bool,

    // The attempt's lease ran out, so the VM stays paused until it is renewed.
    lapsed: bool,

    // A fault pauses the VM until it ends.
    faulted: bool,

    closed: bool,
}

// What pauses and resumes the VM: captures, which need it to stand still, the
// lease of an attempt that another worker may take over, and faults. The VM
// runs only while none of them holds it.
pub struct Gate {
    vmm: Box<dyn Vmm>,

    lease: Option<Box<dyn Lease>>,

    state: Mutex<State>,

    changed: Condvar,
}

impl Gate {
    pub fn new(
        root: &StateRoot,
        vm: &Path,
        process: Option<ProcessIdentity>,
        leased: Option<AttemptId>,
    ) -> Self {
        let vmm = Firecracker {
            api: vm.join(API_SOCKET),
            process,
        };
        let lease = leased.map(|attempt| {
            Box::new(LeaseFile {
                root: root.clone(),
                attempt,
            }) as Box<dyn Lease>
        });
        Self::of(Box::new(vmm), lease)
    }

    fn of(vmm: Box<dyn Vmm>, lease: Option<Box<dyn Lease>>) -> Self {
        Self {
            vmm,
            lease,
            state: Mutex::default(),
            changed: Condvar::new(),
        }
    }

    // Whether the attempt may run for another `margin`.
    pub fn allows(&self, margin: Duration) -> Result<bool> {
        match &self.lease {
            Some(lease) => Ok(lease.left()? > margin),
            None => Ok(true),
        }
    }

    pub fn lapsed(&self) -> bool {
        lock(&self.state).lapsed
    }

    pub fn faulted(&self) -> bool {
        lock(&self.state).faulted
    }

    // Pauses the VM for a fault.
    pub fn fault(&self) -> Result<()> {
        let mut state = lock(&self.state);
        if !state.faulted && !state.held && !state.lapsed {
            self.vmm.pause(Some(PAUSE_TIMEOUT))?;
        }

        state.faulted = true;
        Ok(())
    }

    // Resumes the VM a fault paused, unless something else holds it.
    pub fn unfault(&self) -> Result<()> {
        let mut state = lock(&self.state);
        if state.faulted && !state.held && !state.lapsed {
            self.vmm.resume()?;
        }

        state.faulted = false;
        Ok(())
    }

    // Waits while the attempt has no lease, in which its guest answers nothing,
    // and answers whether the lease is still followed.
    pub(crate) fn wait(&self) -> bool {
        let mut state = lock(&self.state);
        while state.lapsed && !state.closed {
            state = self.sleep(state, CHECK_INTERVAL);
        }
        !state.closed
    }

    pub(crate) fn hold(&self) -> Result<()> {
        let mut state = lock(&self.state);
        // A pause that failed may still have stopped the VM, so a release
        // resumes it either way.
        state.held = true;
        if !state.lapsed && !state.faulted {
            self.vmm.pause(None)?;
        }
        Ok(())
    }

    // Lets the VM run again, unless its lease has run out meanwhile or a
    // fault pauses it.
    pub(crate) fn release(&self) -> Result<()> {
        let mut state = lock(&self.state);
        if state.held {
            state.lapsed = !self.allows(Duration::ZERO)?;
            if !state.lapsed && !state.faulted {
                self.vmm.resume()?;
            }

            state.held = false;
            self.changed.notify_all();
        }
        Ok(())
    }

    // Starts a VM that was restored into a paused one.
    pub(crate) fn start(&self) -> Result<()> {
        lock(&self.state).held = true;
        self.release()
    }

    // Follows the lease once, and answers when to look again.
    fn check(&self) -> Result<Duration> {
        let Some(lease) = &self.lease else {
            return Ok(CHECK_INTERVAL);
        };
        let mut state = lock(&self.state);
        let left = lease.left()?;
        if left.is_zero() && !state.lapsed {
            if !state.held && !state.faulted {
                self.vmm.pause(Some(PAUSE_TIMEOUT))?;
            }

            state.lapsed = true;
            diagnostic::warning!(
                "the sandbox is paused, since its worker has not reached a controller"
            );
        } else if !left.is_zero() && state.lapsed {
            if !state.held && !state.faulted {
                self.vmm.resume()?;
            }

            state.lapsed = false;
            self.changed.notify_all();
            diagnostic::info!("the sandbox goes on, since its worker reached a controller again");
        }
        Ok(left.min(CHECK_INTERVAL).max(MIN_CHECK_INTERVAL))
    }

    fn close(&self) {
        lock(&self.state).closed = true;
        self.changed.notify_all();
    }

    fn sleep<'a>(&self, state: MutexGuard<'a, State>, timeout: Duration) -> MutexGuard<'a, State> {
        self.changed
            .wait_timeout(state, timeout)
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }

    fn run(&self) -> Result<()> {
        loop {
            let next = match self.check() {
                Ok(next) => next,
                // It may not run on, and nothing here can say that it stopped.
                Err(error) => {
                    diagnostic::error!(
                        "the sandbox can't follow its lease and is killed: {}",
                        error.report()
                    );
                    self.close();
                    return self.vmm.kill();
                }
            };
            let state = lock(&self.state);
            if state.closed || self.sleep(state, next).closed {
                return Ok(());
            }
        }
    }
}

// A thread of its own follows the lease, since the supervisor's loop stands
// still during a capture.
pub struct LeaseWatch {
    gate: Arc<Gate>,

    thread: Option<JoinHandle<Result<()>>>,
}

impl LeaseWatch {
    pub fn start(gate: &Arc<Gate>) -> Result<Self> {
        let thread = gate
            .lease
            .is_some()
            .then(|| {
                let gate = Arc::clone(gate);
                thread::Builder::new()
                    .name("lease".into())
                    .spawn(move || gate.run())
            })
            .transpose()?;
        Ok(Self {
            gate: Arc::clone(gate),
            thread,
        })
    }

    pub fn join(mut self) -> Result<()> {
        self.close();
        self.thread
            .take()
            .map_or(Ok(()), |thread| thread.join_named("lease")?)
    }

    fn close(&self) {
        self.gate.close();
    }
}

impl Drop for LeaseWatch {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests;
