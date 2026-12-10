use std::{collections::BTreeMap, fs, path::Path};

use capsid_core::{IgnoreNotFound, files};
use capsid_error::{Error, Result};
use capsid_host::{Entries, PublisherDir, StateRoot};
use capsid_model::{
    PublishedPort, WorkloadId,
    publication::{Admission, Http, Publication, Route, Tcp},
    versions,
};
use serde::{Deserialize, Serialize};

use crate::record::Snapshot;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub schema_version: u32,
    pub workload: WorkloadId,
    pub ports: Vec<PublishedPort>,
    #[serde(default)]
    pub http: Option<Http>,
    pub tcp: Tcp,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Admitting {
    pub schema_version: u32,
    pub admission: Admission,
}

capsid_host::versioned!(Config => versions::STATE_RECORD, Admitting => versions::STATE_RECORD);

#[derive(Serialize)]
struct Stop {
    schema_version: u32,
    workload: WorkloadId,
}

pub fn load_route(path: &Path) -> Result<Route> {
    let route: Route = capsid_host::read_json(path)?;
    if route.version != versions::STATE_RECORD {
        return Err(Error::internal("unsupported publisher route version"));
    }
    // Shape and membership are checked before this route can acknowledge traffic.
    Ok(route)
}

pub fn save_route(path: &Path, route: &Route) -> Result<()> {
    if !route.valid() {
        return Err(Error::internal("invalid publisher route set"));
    }
    Ok(capsid_host::atomic_json(path, route)?)
}

pub(crate) fn read_snapshot(root: &StateRoot, id: WorkloadId) -> Result<Option<Snapshot>> {
    Snapshot::read(&root.publisher(id).status(), id).ignore_not_found()
}

pub(crate) fn alive(snapshot: &Snapshot) -> Result<bool> {
    Ok(snapshot.host_boot_id == capsid_host::boot_id()?
        && capsid_host::process_is_live(&snapshot.process)?)
}

pub fn create_root(root: &StateRoot) -> Result<()> {
    Ok(files::private_directory(&root.publishers())?)
}

pub fn withdraw_all(root: &StateRoot) -> Result<()> {
    for (id, _) in capsid_host::named_entries::<WorkloadId>(&root.publishers(), Entries::Skip)? {
        let state = PublisherState::new(root, id);
        if !state.stopped()? {
            state.request_stop()?;
        }
    }
    Ok(())
}

// The controller's side of one workload's publisher: its declaration, route,
// stop request, and the status the publisher reports back.
pub struct PublisherState<'a> {
    root: &'a StateRoot,
    id: WorkloadId,
    directory: PublisherDir,
}

impl<'a> PublisherState<'a> {
    pub fn new(root: &'a StateRoot, id: WorkloadId) -> Self {
        Self {
            root,
            id,
            directory: root.publisher(id),
        }
    }

    pub fn create_directory(&self) -> Result<()> {
        Ok(files::private_directory(&self.directory)?)
    }

    pub fn inspect(&self) -> Result<Publication> {
        let snapshot = read_snapshot(self.root, self.id)?;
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
                waiting: snapshot.waiting,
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
            waiting: 0,
            connections: BTreeMap::new(),
            error: Some("service publisher is pending or recovering".into()),
        })
    }

    pub fn running(&self) -> Result<bool> {
        Ok(read_snapshot(self.root, self.id)?
            .as_ref()
            .map(alive)
            .transpose()?
            .unwrap_or(false))
    }

    // Stopped when no live publisher reports and none holds the serve lock.
    pub fn stopped(&self) -> Result<bool> {
        if self.running()? {
            return Ok(false);
        }

        let held = capsid_host::try_lock_file(&self.directory.lock())
            .ignore_not_found()?
            .is_some_and(|lock| lock.is_none());
        Ok(!held)
    }

    pub fn mirror(&self, route: &Route) -> Result<()> {
        let path = self.directory.route();
        match load_route(&path) {
            Ok(old) if old == *route => Ok(()),
            Ok(_) => save_route(&path, route),
            Err(error) if error.is_not_found() => save_route(&path, route),
            Err(error) => Err(error),
        }
    }

    pub fn read_route(&self) -> Result<Option<Route>> {
        load_route(&self.directory.route()).ignore_not_found()
    }

    pub fn configure(&self, ports: &[PublishedPort], http: Option<&Http>, tcp: &Tcp) -> Result<()> {
        let config = Config {
            schema_version: versions::STATE_RECORD,
            workload: self.id,
            ports: ports.to_vec(),
            http: http.cloned(),
            tcp: tcp.clone(),
        };
        match capsid_host::read_json_optional::<Config>(&self.directory.config())? {
            Some(old)
                if old.schema_version == versions::STATE_RECORD
                    && old.workload == self.id
                    && old.http == config.http
                    && old.tcp == config.tcp
                    && PublishedPort::same_bindings(&old.ports, &config.ports) =>
            {
                Ok(())
            }
            Some(_) => Err(Error::internal(
                "publisher bindings differ from their immutable declaration",
            )),
            None => Ok(capsid_host::atomic_json(&self.directory.config(), &config)?),
        }
    }

    pub fn admit(&self, admission: &Admission) -> Result<()> {
        let record = Admitting {
            schema_version: versions::STATE_RECORD,
            admission: admission.clone(),
        };
        let path = self.directory.admission();
        if capsid_host::read_json_optional::<Admitting>(&path)?.as_ref() != Some(&record) {
            capsid_host::atomic_json(&path, &record)?;
        }
        Ok(())
    }

    // The service turns connections away until the controller has said more.
    pub fn admission(&self) -> Result<Admission> {
        Ok(
            capsid_host::read_json_optional::<Admitting>(&self.directory.admission())?
                .map_or_else(Admission::default, |record| record.admission),
        )
    }

    pub fn request_stop(&self) -> Result<()> {
        let path = self.directory.stop();
        if !path.try_exists()? {
            capsid_host::atomic_json(
                &path,
                &Stop {
                    schema_version: versions::STATE_RECORD,
                    workload: self.id,
                },
            )?;
        }
        Ok(())
    }

    // A publisher withdrawn while another controller led may serve again.
    pub fn clear_stop(&self) -> Result<()> {
        let path = self.directory.stop();
        if path.try_exists()? && self.stopped()? {
            fs::remove_file(path)?;
        }
        Ok(())
    }
}
