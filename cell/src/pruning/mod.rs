use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
};

use cell_model::{AttemptId, PreparationId, RequestId};
use cell_protocol::ErrorReport;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    fault,
    host::{self, IgnoreNotFound, StateLayout},
    image,
    preparation::{Images, PreparedRecord},
    runs,
    runtime::docker,
    storage::{ArtifactCache, CacheLock, CacheUsage},
    store::{self, ControllerStore, Database},
    supervisor::SupervisorConfig,
    template::State,
    workload::sources,
};

const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PruneRequest {
    pub request_id: RequestId,

    #[serde(default)]
    pub all: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PruneState {
    Running {
        stage: String,
    },

    Complete {
        images: usize,

        artifacts: usize,

        reclaimed_bytes: u64,
    },

    Failed {
        reason: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PruneOperation {
    pub request: PruneRequest,

    pub state: PruneState,
}

#[derive(Default)]
pub(crate) struct Roots {
    pub images: HashSet<String>,
    pub objects: HashSet<String>,
    pub preparations: Vec<(PreparationId, AttemptId)>,
}

#[derive(Serialize, Deserialize)]
struct Plan {
    images: Vec<String>,
    artifacts: Vec<String>,
    conversions: Vec<String>,
    used_before: u64,
    catalog: Vec<PreparationId>,
    #[serde(default)]
    removed_images: usize,
    #[serde(default)]
    removed_artifacts: usize,
}

struct Prepared {
    guard: CacheLock,
    // Retain the lock inodes until conversion records and data have been removed.
    _conversions: Vec<File>,
    plan: Plan,
}

enum Outcome {
    Prepared(Prepared),
    Complete(PruneState),
}

struct Work {
    request: PruneRequest,
    receiver: Receiver<Result<Outcome>>,
}

pub(crate) struct Controller {
    root: PathBuf,
    connection: Connection,
    work: Option<Work>,
}

impl Controller {
    pub fn open(root: &Path) -> Result<Self> {
        let connection = store::open(&root.join("cache/prunes.db"), Database::Prunes)?;
        Ok(Self {
            root: root.to_owned(),
            connection,
            work: None,
        })
    }

    pub fn get(&self, id: RequestId) -> Result<PruneOperation> {
        let record: Option<String> = self
            .connection
            .query_row(
                "SELECT record FROM prunes WHERE request=?1",
                [id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let record = record.ok_or_else(|| Error::not_found("cache prune operation not found"))?;
        Ok(serde_json::from_str(&record)?)
    }

    fn save(&self, operation: &PruneOperation, plan: Option<&Plan>) -> Result<()> {
        self.connection.execute(
            "INSERT INTO prunes(request,record,plan) VALUES(?1,?2,?3) ON
            CONFLICT(request) DO UPDATE SET
            record=excluded.record,plan=COALESCE(excluded.plan,prunes.plan)",
            params![
                operation.request.request_id.to_string(),
                serde_json::to_string(operation)?,
                plan.map(serde_json::to_string).transpose()?
            ],
        )?;
        Ok(())
    }

    pub fn start(
        &mut self,
        request: PruneRequest,
        store: &ControllerStore,
        images: &Images,
    ) -> Result<PruneOperation> {
        match self.get(request.request_id) {
            Ok(operation) if operation.request == request => return Ok(operation),
            Ok(_) => {
                return Err(Error::conflict(
                    "prune request ID was already used with a different policy",
                ));
            }
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(error),
        }

        if self.work.is_some() {
            return Err(Error::busy("another cache prune is in progress"));
        }

        let guard = ArtifactCache::open(&self.root).try_lock()?;
        let roots = roots(&self.root, store, images, request.all)?;
        let operation = PruneOperation {
            request: request.clone(),
            state: PruneState::Running {
                stage: "planning".to_owned(),
            },
        };
        self.save(&operation, None)?;
        let root = self.root.clone();
        let (sender, receiver) = mpsc::channel();
        let request_id = request.request_id;
        thread::spawn(move || {
            let _ = sender.send(prepare(&root, guard, roots, request_id).map(Outcome::Prepared));
        });
        self.work = Some(Work { request, receiver });
        Ok(operation)
    }

    pub fn poll(&mut self, images: &mut Images) -> Result<()> {
        let Some(work) = self.work.take() else {
            return Ok(());
        };
        let outcome = match work.receiver.try_recv() {
            Ok(outcome) => outcome,
            Err(TryRecvError::Empty) => {
                self.work = Some(work);
                return Ok(());
            }
            Err(TryRecvError::Disconnected) => {
                Err(Error::internal("cache collection worker stopped"))
            }
        };
        if let Err(error) = outcome.and_then(|outcome| self.advance(images, &work.request, outcome))
        {
            let failed = PruneOperation {
                request: work.request,
                state: PruneState::Failed {
                    reason: error.report().to_string(),
                },
            };
            self.save(&failed, None)?;
            return Err(error);
        }
        Ok(())
    }

    fn advance(
        &mut self,
        images: &mut Images,
        request: &PruneRequest,
        outcome: Outcome,
    ) -> Result<()> {
        let mut prepared = match outcome {
            Outcome::Prepared(prepared) => prepared,
            Outcome::Complete(state) => {
                let request = request.clone();
                return self.save(&PruneOperation { request, state }, None);
            }
        };
        prepared.plan.catalog = images.eviction_candidates(&prepared.plan.images)?;
        let operation = PruneOperation {
            request: request.clone(),
            state: PruneState::Running {
                stage: "deleting".to_owned(),
            },
        };
        // The journal precedes catalog eviction and canonical cache unlinks.
        self.save(&operation, Some(&prepared.plan))?;
        images.evict(&prepared.plan.catalog)?;
        let root = self.root.clone();
        let request_id = request.request_id;
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let result = fault::point(&root, "prune_planned", request_id)
                .and_then(|()| delete(&root, prepared))
                .and_then(|state| {
                    fault::point(&root, "prune_deleted", request_id)?;
                    Ok(Outcome::Complete(state))
                });
            let _ = sender.send(result);
        });
        self.work = Some(Work {
            request: request.clone(),
            receiver,
        });
        Ok(())
    }

    pub fn recover(&mut self, store: &ControllerStore, images: &mut Images) -> Result<()> {
        let pending: Vec<(String, Option<String>)> = self
            .connection
            .prepare(
                "SELECT record,plan FROM prunes WHERE
            json_extract(record,'$.state.kind')='running'",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<_, _>>()?;
        for (record, previous) in pending {
            let operation: PruneOperation = serde_json::from_str(&record)?;
            let previous: Option<Plan> = previous
                .map(|plan| serde_json::from_str(&plan))
                .transpose()?;
            let guard = ArtifactCache::open(&self.root).lock()?;
            let mut protected = roots(&self.root, store, images, operation.request.all)?;
            if let Some(previous) = &previous {
                protected
                    .images
                    .extend(images.newer_cache_roots(&previous.catalog)?);
                // Data outside the original plan cannot be collected by its retry.
                for entry in entries(&self.root.join("images"))? {
                    if let Some(id) = entry.file_name().to_str().filter(|id| {
                        image::valid_content_id(id) && !previous.images.iter().any(|old| old == id)
                    }) {
                        protected.images.insert(id.to_owned());
                    }
                }
            }

            let mut prepared = prepare(&self.root, guard, protected, operation.request.request_id)?;
            if let Some(previous) = previous {
                prepared.plan.removed_images = previous.removed_images
                    + previous
                        .images
                        .iter()
                        .filter(|id| !self.root.join("images").join(id).exists())
                        .count();
                prepared.plan.removed_artifacts = previous.removed_artifacts
                    + previous
                        .artifacts
                        .iter()
                        .filter(|id| !self.root.join("artifacts").join(id).exists())
                        .count();
                prepared
                    .plan
                    .images
                    .retain(|id| previous.images.contains(id));
                prepared
                    .plan
                    .artifacts
                    .retain(|id| previous.artifacts.contains(id));
                prepared
                    .plan
                    .conversions
                    .retain(|id| previous.conversions.contains(id));
                prepared.plan.used_before = previous.used_before;
            }

            prepared.plan.catalog = images.eviction_candidates(&prepared.plan.images)?;
            self.save(&operation, Some(&prepared.plan))?;
            images.evict(&prepared.plan.catalog)?;
            let state = delete(&self.root, prepared)?;
            self.save(&PruneOperation { state, ..operation }, None)?;
        }
        Ok(())
    }
}

fn roots(root: &Path, store: &ControllerStore, images: &Images, all: bool) -> Result<Roots> {
    let mut roots = images.cache_roots(all)?;
    for template in store.list_templates()? {
        if template.state != State::Deleted {
            roots.images.insert(template.image);
        }
    }

    roots.images.extend(store.list_management_images()?);
    roots.images.extend(store.list_workload_images()?);
    for instance in store.list_instances()? {
        roots.images.insert(instance.spec.image);
    }

    runs::cache_roots(root, &store.list_pending_runs()?, images, &mut roots)?;
    sources::cache_roots(root, store, images, &mut roots)?;
    Ok(roots)
}

fn entries(path: &Path) -> Result<Vec<fs::DirEntry>> {
    Ok(fs::read_dir(path)?.collect::<io::Result<_>>()?)
}

fn prepare(
    root: &Path,
    mut guard: CacheLock,
    mut roots: Roots,
    request_id: RequestId,
) -> Result<Prepared> {
    fault::point(root, "prune_collecting", request_id)?;
    protect_supervisor_images(root, &mut roots)?;
    let claims = claim_conversions(root, &mut roots)?;
    // A cache-hit supervisor can finish after the controller captured its roots.
    // It publishes Ready before releasing its conversion lock. Refresh snapshots
    // after claiming those locks, so that handoff cannot lose the last reference.
    roots.images.extend(crate::preparation::snapshot_images(
        root,
        &roots.preparations,
    )?);
    let required = roots.images.clone();
    guard.protect(&mut roots)?;
    protect_manifest_objects(root, &mut roots, &required)?;
    let plan = Plan {
        images: candidates(root, "images", &roots.images)?,
        artifacts: candidates(root, "artifacts", &roots.objects)?,
        conversions: claims
            .owned
            .into_iter()
            .filter_map(|(key, record)| {
                record
                    .filter(|record| !roots.images.contains(&record.id))
                    .map(|_| key)
            })
            .collect(),
        used_before: guard.usage()?.used_bytes,
        catalog: Vec::new(),
        removed_images: 0,
        removed_artifacts: 0,
    };
    Ok(Prepared {
        guard,
        _conversions: claims.locks,
        plan,
    })
}

// Configs also protect uncertain/orphan supervisors absent from normal listings.
fn protect_supervisor_images(root: &Path, roots: &mut Roots) -> Result<()> {
    for entry in entries(&root.attempts())? {
        if entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<AttemptId>().ok())
            .is_none()
        {
            continue;
        }

        match host::read_json::<SupervisorConfig>(&entry.path().join("supervisor.json")) {
            Ok(config) => {
                roots.images.insert(config.spec.image);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

struct Claims {
    locks: Vec<File>,
    owned: Vec<(String, Option<PreparedRecord>)>,
}

fn claim_conversions(root: &Path, roots: &mut Roots) -> Result<Claims> {
    let mut claims = Claims {
        locks: Vec::new(),
        owned: Vec::new(),
    };
    for entry in entries(&root.join("conversions"))? {
        let Some(key) = entry
            .file_name()
            .to_str()
            .filter(|name| image::valid_content_id(name))
            .map(str::to_owned)
        else {
            continue;
        };
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(entry.path().join("owner.lock"))?;
        let claimed = match lock.try_lock() {
            Ok(()) => true,
            Err(TryLockError::WouldBlock) => false,
            Err(TryLockError::Error(error)) => return Err(error.into()),
        };
        let record: Option<PreparedRecord> =
            host::read_json_optional(&entry.path().join("ready.json"))?;
        if let Some(record) = &record {
            if !image::valid_content_id(&record.id)
                || record
                    .conversion
                    .as_ref()
                    .is_none_or(|value| value.hex() != key)
            {
                return Err(Error::internal("cached conversion identity is corrupt"));
            }

            if !claimed {
                roots.images.insert(record.id.clone());
            }
        }

        if claimed {
            claims.owned.push((key, record));
            claims.locks.push(lock);
        }
    }
    Ok(claims)
}

fn protect_manifest_objects(
    root: &Path,
    roots: &mut Roots,
    required: &HashSet<String>,
) -> Result<()> {
    for id in &roots.images {
        if !image::valid_content_id(id) {
            return Err(Error::internal(
                "cache reference has an invalid prepared image ID",
            ));
        }

        let path = root.join("images").join(id).join("prepared.json");
        let file = match File::open(&path) {
            Ok(file) => file,
            // A writer's pinned manifest may still be in private staging.
            Err(error) if error.kind() == io::ErrorKind::NotFound && !required.contains(id) => {
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let mut bytes = Vec::new();
        file.take(MAX_MANIFEST_BYTES + 1).read_to_end(&mut bytes)?;
        let (objects, _) = image::manifest_requirements(id, &bytes)?;
        roots.objects.extend(
            objects
                .into_iter()
                .map(|object| object.digest.hex().to_owned()),
        );
    }
    Ok(())
}

fn candidates(root: &Path, parent: &str, protected: &HashSet<String>) -> Result<Vec<String>> {
    Ok(entries(&root.join(parent))?
        .into_iter()
        .filter_map(|entry| {
            entry
                .file_name()
                .to_str()
                .filter(|name| image::valid_content_id(name) && !protected.contains(*name))
                .map(str::to_owned)
        })
        .collect())
}

fn remove_file(path: &Path) -> Result<()> {
    fs::remove_file(path).ignore_not_found()?;
    Ok(())
}

fn delete(root: &Path, prepared: Prepared) -> Result<PruneState> {
    for key in &prepared.plan.conversions {
        let directory = root.join("conversions").join(key);
        remove_file(&directory.join("ready.json"))?;
        host::sync_directory(directory)?;
        // Never unlink owner.lock: a waiting builder must retain the same inode.
    }

    for id in &prepared.plan.images {
        if let Ok(image) = image::container_image(root, id) {
            docker::forget_image(root, id, &image.manifest)?;
        }

        fs::remove_dir_all(root.join("images").join(id)).ignore_not_found()?;
    }

    host::sync_directory(root.join("images"))?;
    for id in &prepared.plan.artifacts {
        remove_file(&root.join("artifacts").join(id))?;
    }

    host::sync_directory(root.join("artifacts"))?;
    let CacheUsage { used_bytes, .. } = prepared.guard.usage()?;
    Ok(PruneState::Complete {
        images: prepared.plan.removed_images + prepared.plan.images.len(),
        artifacts: prepared.plan.removed_artifacts + prepared.plan.artifacts.len(),
        reclaimed_bytes: prepared.plan.used_before.saturating_sub(used_bytes),
    })
}

#[cfg(test)]
mod tests;
