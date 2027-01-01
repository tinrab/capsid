use std::process::{self, Child, Command};

use capsid_core::{files, testing::Result};
use capsid_disk::{Disk, DiskClaims};
use capsid_host::{ProcessOnBoot, StateRoot};
use capsid_model::{ProcessIdentity, volume::State};

use crate::{
    controller::reserves_resources,
    provision::{self, WorkerStatus},
    testing::volume,
};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn test_failed_and_deleting_jobs_reserve_resources_until_the_formatter_terminates() -> Result {
    let root = tempfile::tempdir()?;
    let state_root = StateRoot::new(root.path());
    let mut volume = volume();
    let path = state_root.volume(volume.id);
    files::private_directory(&path)?;
    capsid_host::atomic_json(
        &path.worker(),
        &WorkerStatus {
            id: volume.id,
            attempt: volume.attempt,
            // A mismatched start time represents a terminated worker even
            // while its separately tracked formatter still runs.
            process: ProcessOnBoot {
                process: ProcessIdentity {
                    pid: process::id(),
                    start_ticks: 0,
                },
                boot: capsid_host::boot_id()?,
            },
        },
    )?;
    let mut claims =
        DiskClaims::acquire(&state_root, vec![Disk::Volume(volume.id)], volume.attempt)?;
    let mut command = Command::new("sleep");
    command.arg("60");
    let mut formatter = ChildGuard(claims.spawn(&mut command)?);
    assert!(provision::dead(&state_root, &volume)?);
    for state in [
        State::Deleting,
        State::Failed {
            reason: "worker lost".into(),
        },
    ] {
        volume.state = state;
        assert!(reserves_resources(&state_root, &volume)?);
    }
    formatter.0.kill()?;
    formatter.0.wait()?;
    claims.release()?;
    assert!(!reserves_resources(&state_root, &volume)?);
    volume.state = State::Deleting;
    assert!(!reserves_resources(&state_root, &volume)?);
    Ok(())
}
