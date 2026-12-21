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

const SHORTEST_CHECK: Duration = Duration::from_millis(1);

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
        Ok(left.min(CHECK_INTERVAL).max(SHORTEST_CHECK))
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
mod tests {
    use capsid_core::testing::Result;
    use capsid_error::Error;

    use super::*;

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    enum Vm {
        #[default]
        Running,
        Paused,
        Killed,
    }

    #[derive(Default)]
    struct Fake {
        vm: Mutex<Vm>,
        stuck: bool,
    }

    impl Vmm for Arc<Fake> {
        fn pause(&self, _timeout: Option<Duration>) -> super::Result<()> {
            if self.stuck {
                return Err(Error::timed_out("the VM did not stop"));
            }
            *lock(&self.vm) = Vm::Paused;
            Ok(())
        }

        fn resume(&self) -> super::Result<()> {
            *lock(&self.vm) = Vm::Running;
            Ok(())
        }

        fn kill(&self) -> super::Result<()> {
            *lock(&self.vm) = Vm::Killed;
            Ok(())
        }
    }

    impl Lease for Arc<Mutex<Duration>> {
        fn left(&self) -> super::Result<Duration> {
            Ok(*lock(self))
        }
    }

    const RENEWED: Duration = Duration::from_secs(20);

    struct Fixture {
        vmm: Arc<Fake>,
        left: Arc<Mutex<Duration>>,
        gate: Arc<Gate>,
    }

    impl Fixture {
        fn new(stuck: bool) -> Self {
            let vmm = Arc::new(Fake {
                stuck,
                ..Fake::default()
            });
            let left = Arc::new(Mutex::new(RENEWED));
            Self {
                gate: Arc::new(Gate::of(
                    Box::new(Arc::clone(&vmm)),
                    Some(Box::new(Arc::clone(&left))),
                )),
                vmm,
                left,
            }
        }

        fn lease(&self, left: Duration) -> Result<Vm> {
            *lock(&self.left) = left;
            self.gate.check()?;
            Ok(self.vm())
        }

        fn vm(&self) -> Vm {
            *lock(&self.vmm.vm)
        }
    }

    #[test]
    fn test_the_vm_runs_only_while_its_lease_does() -> Result {
        let fixture = Fixture::new(false);
        assert_eq!(fixture.lease(RENEWED)?, Vm::Running);
        assert_eq!(fixture.lease(Duration::ZERO)?, Vm::Paused);
        assert!(fixture.gate.lapsed());
        assert_eq!(fixture.lease(RENEWED)?, Vm::Running);
        assert!(!fixture.gate.lapsed());
        Ok(())
    }

    #[test]
    fn test_the_end_of_a_capture_does_not_undo_a_lease_that_ran_out() -> Result {
        let fixture = Fixture::new(false);
        fixture.gate.hold()?;
        assert_eq!(fixture.lease(Duration::ZERO)?, Vm::Paused);
        fixture.gate.release()?;
        assert_eq!(fixture.vm(), Vm::Paused);
        assert_eq!(fixture.lease(RENEWED)?, Vm::Running);

        // The thread has not looked yet.
        fixture.gate.hold()?;
        *lock(&fixture.left) = Duration::ZERO;
        fixture.gate.release()?;
        assert_eq!(fixture.vm(), Vm::Paused);
        assert!(fixture.gate.lapsed());
        Ok(())
    }

    #[test]
    fn test_a_renewed_lease_does_not_resume_the_vm_under_a_capture() -> Result {
        let fixture = Fixture::new(false);
        assert_eq!(fixture.lease(Duration::ZERO)?, Vm::Paused);
        fixture.gate.hold()?;
        assert_eq!(fixture.lease(RENEWED)?, Vm::Paused);
        fixture.gate.release()?;
        assert_eq!(fixture.vm(), Vm::Running);
        Ok(())
    }

    #[test]
    fn test_a_restore_without_a_lease_waits_for_one() -> Result {
        let fixture = Fixture::new(false);
        *lock(&fixture.left) = Duration::ZERO;
        fixture.gate.start()?;
        assert!(fixture.gate.lapsed());
        assert_eq!(fixture.lease(RENEWED)?, Vm::Running);
        Ok(())
    }

    #[test]
    fn test_a_fault_keeps_the_vm_paused_through_a_capture_and_a_lease() -> Result {
        let fixture = Fixture::new(false);
        fixture.gate.fault()?;
        assert!(fixture.gate.faulted());
        assert_eq!(fixture.vm(), Vm::Paused);
        fixture.gate.hold()?;
        fixture.gate.release()?;
        assert_eq!(fixture.vm(), Vm::Paused);
        assert_eq!(fixture.lease(Duration::ZERO)?, Vm::Paused);
        assert_eq!(fixture.lease(RENEWED)?, Vm::Paused);
        fixture.gate.unfault()?;
        assert_eq!(fixture.vm(), Vm::Running);
        Ok(())
    }

    #[test]
    fn test_a_fault_that_ends_under_a_capture_leaves_the_vm_to_it() -> Result {
        let fixture = Fixture::new(false);
        fixture.gate.hold()?;
        fixture.gate.fault()?;
        fixture.gate.unfault()?;
        assert_eq!(fixture.vm(), Vm::Paused);
        fixture.gate.release()?;
        assert_eq!(fixture.vm(), Vm::Running);
        Ok(())
    }

    #[test]
    fn test_a_vm_that_does_not_stop_is_killed() -> Result {
        let fixture = Fixture::new(true);
        *lock(&fixture.left) = Duration::ZERO;
        LeaseWatch::start(&fixture.gate)?.join()?;
        assert_eq!(fixture.vm(), Vm::Killed);
        Ok(())
    }
}
