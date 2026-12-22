use std::{
    fs::File,
    os::unix::fs::FileExt,
    path::Path,
    process::{self, Child, Command},
};

use capsid_core::{Category, files, testing::Result, units::mib};
use capsid_disk::{Disk, DiskClaims};
use capsid_host::{ProcessOnBoot, StateRoot};
use capsid_model::{
    AttemptId, NodeId, ProcessIdentity, ProjectId, RequestId, RuntimeMode, VolumeId,
    checkpoint::Modified,
    volume::{Filesystem, Source, Spec, State, Volume},
};
use capsid_store::testing::valid_name;
use capsid_transfer::{modified, set_modified};

use crate::{
    check_backend,
    controller::reserves_resources,
    provision::{self, Config, WorkerStatus},
    transfer,
};

fn volume() -> Volume {
    Volume {
        created_by: None,
        project: ProjectId::DEFAULT,
        source: None,
        moving: None,
        move_error: None,
        owner: None,
        spare: false,
        backup: None,
        backups: None,
        worker: NodeId::new(),
        id: VolumeId::new(),
        attempt: AttemptId::new(),
        request_id: RequestId::new(),
        spec: Spec {
            runtime: Default::default(),
            filesystem: Filesystem::Ext4,
            name: valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
        state: State::Creating,
    }
}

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

// A sandbox asleep in a checkpoint wakes only if nobody wrote to its
// volumes meanwhile, which their modification times tell.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_moved_volume_keeps_the_time_it_was_last_written_to() -> Result {
    let root = tempfile::tempdir()?;
    let host = |name: &str| StateRoot::new(root.path().join(name));
    let (from, controller, to) = (host("from"), host("controller"), host("to"));
    let old = volume();
    let data = from.volume(old.id).data();
    files::private_directory(&from.volume(old.id))?;
    let file = File::create(&data)?;
    file.set_len(mib(old.spec.size_mib))?;
    file.write_all_at(b"kept", 4096)?;
    let written = Modified {
        seconds: 1_700_000_000,
        nanoseconds: 123_456_789,
    };
    set_modified(&file, written)?;

    transfer::upload(&from, &old, async |step| {
        transfer::receive(&controller, &old, step)
    })
    .await?;
    let mut new = volume();
    new.source = Some(Source::Volume { id: old.id });
    let folder = to.volume(new.id);
    files::private_directory(&folder)?;
    capsid_host::atomic_json(
        &folder.config(),
        &Config {
            id: new.id,
            attempt: new.attempt,
            spec: new.spec.clone(),
            mode: RuntimeMode::Confined,
        },
    )?;
    transfer::import(&to, &new, async |part, offset| {
        transfer::read(&controller, old.id, &part, offset)
    })
    .await?;
    assert_eq!(modified(&folder.data())?, written);
    let mut kept = [0; 4];
    File::open(folder.data())?.read_exact_at(&mut kept, 4096)?;
    assert_eq!(&kept, b"kept");
    Ok(())
}

#[test]
fn test_volatile_storage_is_rejected_without_modifying_it() {
    let error = check_backend(Path::new("/dev/shm")).err();
    assert!(error.is_some_and(|error| error.category() == Category::Unsupported));
}
