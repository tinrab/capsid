use std::collections::BTreeSet;

use capsid_core::{named_enum, units::DAY_MS};
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    DatasetId, InstanceId, Name, NodeId, RequestId, Valid, VolumeId,
    access::Principal,
    dataset::{Dataset, Version},
    image::build::{Build, BuildRequest, State},
    time::UnixMillis,
    volume::{Spec, Volume},
};
use rusqlite::{Connection, ToSql, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, datasets,
        projects::{self, quota},
    },
    scope::in_scope,
};

// What no build used for this long goes.
const STORAGE_TTL_MS: u64 = 14 * DAY_MS;

const MAX_ACTIVE_BUILDS: u64 = 256;

const BUILD_BY_ID: &str = "SELECT record FROM image_builds WHERE id = ?1";

const INSERT_BUILD: &str = "
    INSERT INTO image_builds (id, project, state, record)
    VALUES (?1, ?2, json_extract(?3, '$.state.kind'), ?3)";

const UPDATE_BUILD: &str = "
    UPDATE image_builds SET state = json_extract(?2, '$.state.kind'), record = ?2 WHERE id = ?1";

const LIST_BUILDS: &str = concat!(
    "SELECT record FROM image_builds WHERE ",
    in_scope!("?1"),
    " ORDER BY rowid DESC"
);

const LIST_ACTIVE_BUILDS: &str = "
    SELECT record FROM image_builds WHERE state IN ('waiting', 'running', 'storing')
    ORDER BY rowid";

const COUNT_ACTIVE_BUILDS: &str = concat!(
    "SELECT COUNT(*) FROM image_builds
    WHERE state IN ('waiting', 'running', 'storing') AND (",
    in_scope!("?1"),
    ")"
);

const INSERT_VOLUME: &str =
    "INSERT INTO build_storage (id, kind, used_at) VALUES (?1, 'volume', ?2)";

const INSERT_DATASET: &str = "INSERT INTO build_storage (id, kind, used_at) VALUES (?1, ?2, ?3)";

const USE_STORAGE: &str = "UPDATE build_storage SET used_at = ?2 WHERE id = ?1";

const LIST_VOLUMES: &str = "SELECT id FROM build_storage WHERE kind = 'volume' AND used_at <= ?1";

const LIST_DATASETS: &str = "SELECT id FROM build_storage WHERE kind = ?1 AND used_at <= ?2";

const FORGET_STORAGE: &str = "
    DELETE FROM build_storage
    WHERE id NOT IN (SELECT id FROM volumes WHERE state <> 'removed')
        AND id NOT IN (SELECT id FROM datasets)";

named_enum! {
    // What the versions of a dataset that builds write are.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum BuildOutput {
        Cache = "cache",
        Images = "images",
    }
}

fn get(connection: &Connection, id: RequestId) -> Result<Option<Build>> {
    records::get(connection, BUILD_BY_ID, [id])
}

impl ControllerStore {
    pub fn find_image_build(&self, id: RequestId) -> Result<Build> {
        let tx = self.connection.snapshot()?;
        match get(&tx, id)? {
            Some(build) if projects::visible(&tx, self.scope, build.project)? => Ok(build),
            _ => Err(StoreError::missing(Resource::Build, id)),
        }
    }

    // The build that the request started already.
    pub fn replay_image_build(&self, request: &BuildRequest) -> Result<Option<Build>> {
        let tx = self.connection.snapshot()?;
        let Some(build) = get(&tx, request.request_id)? else {
            return Ok(None);
        };
        if build.request != *request || !projects::visible(&tx, self.scope, build.project)? {
            return Err(StoreError::conflict(
                "request ID was already used for a different build",
            ));
        }
        Ok(Some(build))
    }

    // Of the last day, the newest first.
    pub fn list_image_builds(&self) -> Result<Vec<Build>> {
        records::list(&self.connection, LIST_BUILDS, [self.scope.glob()])
    }

    // The builds that the controller still has something to do for, the oldest
    // first.
    pub fn list_active_image_builds(&self) -> Result<Vec<Build>> {
        records::list(&self.connection, LIST_ACTIVE_BUILDS, [])
    }

    // Records a new build, which keeps the version of its context from now on.
    pub fn add_image_build(&mut self, build: &mut Build) -> Result<()> {
        let tx = self.connection.write()?;
        quota::admit_queued(
            &tx,
            build.project,
            COUNT_ACTIVE_BUILDS,
            MAX_ACTIVE_BUILDS,
            "build queue",
        )?;
        datasets::pin(&tx, build.project, &mut build.run.launch.datasets)?;
        records::execute(
            &tx,
            INSERT_BUILD,
            params![build.id(), build.project, records::encode(build)?],
        )?;
        tx.commit()
    }

    pub fn update_image_build(&mut self, build: &Build) -> Result<()> {
        let tx = self.connection.write()?;
        if get(&tx, build.id())?.as_ref() == Some(build) {
            return Ok(());
        }

        records::update(
            &tx,
            UPDATE_BUILD,
            params![build.id(), records::encode(build)?],
            Resource::Build,
            build.id(),
        )?;
        tx.commit()
    }

    // Ends a build that hasn't its image yet; what it started is the caller's to
    // stop.
    pub fn cancel_image_build(&mut self, id: RequestId) -> Result<Build> {
        let mut build = self.find_image_build(id)?;
        if matches!(build.state, State::Waiting { .. } | State::Running) {
            build.state = State::Cancelled;
            self.update_image_build(&build)?;
        }
        Ok(build)
    }

    // A volume on which the builds of the project keep what their steps made.
    pub fn create_build_volume(
        &mut self,
        spec: Valid<Spec>,
        worker: NodeId,
        now: UnixMillis,
    ) -> Result<Volume> {
        self.create_volume_with(RequestId::new(), spec, worker, now, |connection, volume| {
            records::execute(connection, INSERT_VOLUME, params![volume.id, now])?;
            Ok(())
        })
    }

    // A dataset of which each build writes a version.
    pub fn create_build_dataset(
        &mut self,
        name: &Name,
        holds: BuildOutput,
        now: UnixMillis,
    ) -> Result<Dataset> {
        self.create_dataset_with(RequestId::new(), name, now, |connection, dataset| {
            records::execute(
                connection,
                INSERT_DATASET,
                params![dataset.id, holds.as_str(), now],
            )?;
            Ok(())
        })
    }

    // Notes that a build uses the volume or the dataset. False for one that
    // wasn't made for builds.
    pub fn use_build_storage(&mut self, id: impl ToSql, now: UnixMillis) -> Result<bool> {
        let tx = self.connection.write()?;
        let used = records::execute(&tx, USE_STORAGE, params![id, now])?;
        tx.commit()?;
        Ok(used > 0)
    }

    // Removes the volumes and datasets that no build used for a while, and in the
    // others what builds are done with. What a sandbox still mounts stays until
    // that is gone.
    pub fn expire_build_storage(&mut self, now: UnixMillis) -> Result<()> {
        let old = now.before(STORAGE_TTL_MS);
        for id in records::values::<VolumeId>(&self.connection, LIST_VOLUMES, [old])? {
            tolerate(self.remove_volume(id, RequestId::new(), now))?;
        }

        for &kind in BuildOutput::ALL {
            for id in self.list_build_datasets(kind, old)? {
                tolerate(self.remove_dataset(id, None))?;
            }

            for id in self.list_build_datasets(kind, now)? {
                self.remove_build_outputs(id, kind)?;
            }
        }

        let tx = self.connection.write()?;
        records::execute(&tx, FORGET_STORAGE, [])?;
        tx.commit()
    }

    fn list_build_datasets(&self, kind: BuildOutput, until: UnixMillis) -> Result<Vec<DatasetId>> {
        records::values(
            &self.connection,
            LIST_DATASETS,
            params![kind.as_str(), until],
        )
    }

    // The archive of an image goes once it is stored, and a cache once there is a
    // newer one.
    fn remove_build_outputs(&mut self, dataset: DatasetId, kind: BuildOutput) -> Result<()> {
        let active: BTreeSet<InstanceId> = self
            .list_active_image_builds()?
            .iter()
            .filter_map(|build| build.instance)
            .collect();
        let versions = match self.inspect_dataset(dataset) {
            Err(error) if !error.is_infrastructure() => return Ok(()),
            inspection => inspection?.versions,
        };
        for (position, version) in versions.iter().enumerate() {
            let needed = match kind {
                BuildOutput::Cache => position == 0,
                BuildOutput::Images => {
                    writer(version).is_some_and(|instance| active.contains(&instance))
                }
            };
            if !needed {
                tolerate(self.remove_dataset(dataset, Some(version.number)))?;
            }
        }
        Ok(())
    }

    // The version of the dataset that a build's sandbox wrote.
    pub fn find_build_output(&self, name: &Name, instance: InstanceId) -> Result<Option<Version>> {
        let versions = self.inspect_dataset(name.as_str())?.versions;
        Ok(versions
            .into_iter()
            .find(|version| writer(version) == Some(instance)))
    }
}

fn writer(version: &Version) -> Option<InstanceId> {
    match &version.created_by {
        Some(Principal::Guest { instance, .. }) => Some(*instance),
        _ => None,
    }
}

fn tolerate<T>(removed: Result<T>) -> Result<()> {
    match removed {
        Err(error) if error.is_infrastructure() => Err(error),
        _ => Ok(()),
    }
}
