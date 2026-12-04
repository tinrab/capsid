use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions, TryLockError},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

use capsid_host::{IgnoreNotFound, StateLayout};
use capsid_model::{
    PublishedPort, WorkloadId,
    publication::{Http, Publication, Route},
    versions,
};
use serde::{Deserialize, Serialize};

use super::{
    http,
    wire::{self, Snapshot},
};
use crate::error::{Error, Result};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub version: u32,
    pub workload: WorkloadId,
    pub ports: Vec<PublishedPort>,
    #[serde(default)]
    pub http: Option<Http>,
}

#[derive(Serialize)]
struct Stop {
    version: u32,
    workload: WorkloadId,
}

pub(crate) fn read_snapshot(root: &Path, id: WorkloadId) -> Result<Option<Snapshot>> {
    Snapshot::read(&root.publisher(id).status(), id).ignore_not_found()
}

pub(crate) fn alive(snapshot: &Snapshot) -> Result<bool> {
    Ok(snapshot.host_boot_id == capsid_host::boot_id()?
        && capsid_host::process_is_live(&snapshot.process)?)
}

pub(crate) fn inspect(root: &Path, id: WorkloadId) -> Result<Publication> {
    let snapshot = read_snapshot(root, id)?;
    if let Some(snapshot) = snapshot
        && alive(&snapshot)?
    {
        return Ok(Publication {
            sampled_at: snapshot.metrics.map(|metrics| metrics.collected_at),
            http: snapshot.http,
            generation: Some(snapshot.generation),
            targets: snapshot.targets,
            bound: snapshot.bound,
            process: Some(snapshot.process),
            connections: snapshot.connections,
            error: snapshot.error,
        });
    }
    Ok(Publication {
        sampled_at: None,
        http: None,
        generation: None,
        targets: Vec::new(),
        bound: false,
        process: None,
        connections: BTreeMap::new(),
        error: Some("service publisher is pending or recovering".into()),
    })
}

pub(crate) fn stopped(root: &Path, id: WorkloadId) -> Result<bool> {
    if running(root, id)? {
        return Ok(false);
    }

    let path = root.publisher(id).lock();
    let Some(file) = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)
        .ignore_not_found()?
    else {
        return Ok(true);
    };
    match file.try_lock() {
        Ok(()) => {
            file.unlock()?;
            Ok(true)
        }
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

pub(crate) fn mirror(root: &Path, id: WorkloadId, route: &Route) -> Result<()> {
    let path = root.publisher(id).route();
    match wire::load_route(&path) {
        Ok(old) if old == *route => Ok(()),
        Ok(_) => Ok(wire::save_route(&path, route)?),
        Err(error) if error.is_not_found() => Ok(wire::save_route(&path, route)?),
        Err(error) => Err(error),
    }
}

pub(crate) fn configure(
    root: &Path,
    id: WorkloadId,
    ports: &[PublishedPort],
    http: Option<&Http>,
) -> Result<()> {
    let dir = root.publisher(id);
    let config = Config {
        version: versions::STATE_RECORD,
        workload: id,
        ports: ports.to_vec(),
        http: http.cloned(),
    };
    match capsid_host::read_json_optional::<Config>(&dir.config())? {
        Some(old)
            if old.version == versions::STATE_RECORD
                && old.workload == id
                && old.http == config.http
                && PublishedPort::same_bindings(&old.ports, &config.ports) =>
        {
            Ok(())
        }
        Some(_) => Err(Error::internal(
            "publisher bindings differ from their immutable declaration",
        )),
        None => {
            capsid_host::atomic_json(&dir.config(), &config)?;
            Ok(())
        }
    }
}

pub(crate) fn write_http_policy(
    root: &Path,
    id: WorkloadId,
    generation: u64,
    accepting: bool,
) -> Result<()> {
    let policy = http::Policy {
        generation,
        accepting,
    };
    let path = root.publisher(id).http_policy();
    let current = capsid_host::read_json_optional::<http::Policy>(&path)?;
    if current.as_ref() != Some(&policy) {
        capsid_host::atomic_json(&path, &policy)?;
    }
    Ok(())
}

pub(crate) fn read_route(root: &Path, id: WorkloadId) -> Result<Option<Route>> {
    wire::load_route(&root.publisher(id).route()).ignore_not_found()
}

pub(crate) fn running(root: &Path, id: WorkloadId) -> Result<bool> {
    Ok(read_snapshot(root, id)?
        .as_ref()
        .map(alive)
        .transpose()?
        .unwrap_or(false))
}

pub(crate) fn open_directory(root: &Path, id: WorkloadId) -> Result<()> {
    Ok(capsid_host::private_directory(&root.publisher(id))?)
}

pub(crate) fn open_root(root: &Path) -> Result<()> {
    Ok(capsid_host::private_directory(&root.publishers())?)
}

pub(crate) fn request_stop(root: &Path, id: WorkloadId) -> Result<()> {
    let path = root.publisher(id).stop();
    if !path.exists() {
        capsid_host::atomic_json(
            &path,
            &Stop {
                version: versions::STATE_RECORD,
                workload: id,
            },
        )?;
    }
    Ok(())
}

// A publisher withdrawn while another controller led may serve again.
pub(crate) fn clear_stop(root: &Path, id: WorkloadId) -> Result<()> {
    let path = root.publisher(id).stop();
    if path.exists() && stopped(root, id)? {
        fs::remove_file(path)?;
    }
    Ok(())
}

pub(crate) fn withdraw_all(root: &Path) -> Result<()> {
    for entry in fs::read_dir(root.publishers())? {
        let entry = entry?;
        let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<WorkloadId>().ok())
        else {
            continue;
        };
        if !stopped(root, id)? {
            request_stop(root, id)?;
        }
    }
    Ok(())
}
