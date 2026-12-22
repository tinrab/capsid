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

const RENEWED_TTL: Duration = Duration::from_secs(20);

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
        let left = Arc::new(Mutex::new(RENEWED_TTL));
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
    assert_eq!(fixture.lease(RENEWED_TTL)?, Vm::Running);
    assert_eq!(fixture.lease(Duration::ZERO)?, Vm::Paused);
    assert!(fixture.gate.lapsed());
    assert_eq!(fixture.lease(RENEWED_TTL)?, Vm::Running);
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
    assert_eq!(fixture.lease(RENEWED_TTL)?, Vm::Running);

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
    assert_eq!(fixture.lease(RENEWED_TTL)?, Vm::Paused);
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
    assert_eq!(fixture.lease(RENEWED_TTL)?, Vm::Running);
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
    assert_eq!(fixture.lease(RENEWED_TTL)?, Vm::Paused);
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
