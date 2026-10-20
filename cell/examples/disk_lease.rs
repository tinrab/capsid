//! Disk-ownership probe for the repository's real-VM acceptance driver.

use std::{io, path::Path};

use cell::{
    disk::{Disk, DiskLease},
    domain::{AttemptId, InstanceId, ProcessIdentity, VolumeId},
};

fn main() -> io::Result<()> {
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    if let [operation, pid, start_ticks] = arguments.as_slice()
        && operation == "kill"
    {
        return cell::host::terminate_process(&ProcessIdentity {
            pid: pid.parse().map_err(io::Error::other)?,
            start_ticks: start_ticks.parse().map_err(io::Error::other)?,
        });
    }
    let [operation, root, id] = arguments.as_slice() else {
        return Err(io::Error::other(
            "use claim|remove ROOT INSTANCE or claim-volume|remove-volume ROOT VOLUME",
        ));
    };
    let disk = if operation.ends_with("-volume") {
        Disk::Volume(id.parse::<VolumeId>().map_err(io::Error::other)?)
    } else {
        Disk::Instance(id.parse::<InstanceId>().map_err(io::Error::other)?)
    };
    match operation.as_str() {
        "claim" | "claim-volume" => {
            DiskLease::acquire(Path::new(root), disk, AttemptId::new())?.release()
        }
        "remove" | "remove-volume" => {
            drop(DiskLease::begin_removal(Path::new(root), disk)?);
            Ok(())
        }
        _ => Err(io::Error::other("unknown disk probe operation")),
    }
}
