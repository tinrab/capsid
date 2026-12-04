use std::{error::Error, path::Path};

use capsid::disk::{Disk, DiskLease};
use capsid_model::{AttemptId, InstanceId, ProcessIdentity, VolumeId};

fn main() -> Result<(), Box<dyn Error>> {
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    if let [operation, pid, start_ticks] = arguments.as_slice()
        && operation == "kill"
    {
        capsid_host::terminate_process(&ProcessIdentity {
            pid: pid.parse()?,
            start_ticks: start_ticks.parse()?,
        })?;
        return Ok(());
    }

    let [operation, root, id] = arguments.as_slice() else {
        return Err(
            "use claim|remove ROOT INSTANCE or claim-volume|remove-volume ROOT VOLUME".into(),
        );
    };
    let disk = if operation.ends_with("-volume") {
        Disk::Volume(id.parse::<VolumeId>()?)
    } else {
        Disk::Instance(id.parse::<InstanceId>()?)
    };
    match operation.as_str() {
        "claim" | "claim-volume" => {
            Ok(DiskLease::acquire(Path::new(root), disk, AttemptId::new())?.release()?)
        }
        "remove" | "remove-volume" => {
            drop(DiskLease::begin_removal(Path::new(root), disk)?);
            Ok(())
        }
        _ => Err("unknown disk probe operation".into()),
    }
}
