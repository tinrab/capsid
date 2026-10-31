//! Durable, explicit cache collection coordinated with the controller's writer.

use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
};

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::{
    domain::{AttemptId, PreparationId, RequestId, Runtime},
    fault, host, image,
    preparation::{ImageJobs, PreparedRecord},
    runs,
    runtime::docker,
    storage::{ArtifactCache, CacheLock, CacheUsage},
    store::{self, ControllerStore},
    supervisor::SupervisorConfig,
    template::State,
    workload::sources,
};

/// Explicit collection policy, with a stable mutation identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PruneRequest {
    /// Retrying this ID observes the same operation and never starts another sweep.
    pub request_id: RequestId,
    /// Also evict unused named images. Retained instances and live work stay pinned.
    #[serde(default)]
    pub all: bool,
}

/// Observable collection progress, independent of client connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PruneState {
    /// The operation survives disconnection and resumes after daemon restart.
    Running {
        /// Current bounded unit of work.
        stage: String,
    },
    /// Cache files have been removed and directory updates flushed.
    Complete {
        /// Number of prepared-image directories removed.
        images: usize,
        /// Number of canonical artifact names removed.
        artifacts: usize,
        /// Decrease in charged cache bytes, counting each inode once.
        reclaimed_bytes: u64,
    },
    /// Collection stopped; an explicit new request can collect remaining orphans.
    Failed {
        /// Cause of failure. No active references are deliberately removed.
        reason: String,
    },
}

/// Durable pruning result, addressable by its original request ID.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PruneOperation {
    /// Immutable request and policy.
    pub request: PruneRequest,
    /// Current result.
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
    receiver: Receiver<io::Result<Outcome>>,
}

/// Only the controller thread writes operation state or evicts catalog entries.
/// Filesystem walks and deletion run on a separate thread under the cache lock.
pub(crate) struct Pruner {
    root: PathBuf,
    connection: Connection,
    work: Option<Work>,
}

impl Pruner {
    pub fn open(root: &Path) -> io::Result<Self> {
        let connection = store::open(&root.join("cache/prunes.db")).map_err(io::Error::other)?;
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS prunes(request TEXT PRIMARY KEY,record TEXT
            NOT NULL,plan TEXT);",
            )
            .map_err(io::Error::other)?;
        Ok(Self {
            root: root.to_owned(),
            connection,
            work: None,
        })
    }

    pub fn get(&self, id: RequestId) -> io::Result<PruneOperation> {
        let record: Option<String> = self
            .connection
            .query_row(
                "SELECT record FROM prunes WHERE request=?1",
                [id.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        serde_json::from_str(&record.ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "cache prune operation not found")
        })?)
        .map_err(io::Error::other)
    }

    fn save(&self, operation: &PruneOperation, plan: Option<&Plan>) -> io::Result<()> {
        self.connection
            .execute(
                "INSERT INTO prunes(request,record,plan) VALUES(?1,?2,?3) ON
            CONFLICT(request) DO UPDATE SET
            record=excluded.record,plan=COALESCE(excluded.plan,prunes.plan)",
                params![
                    operation.request.request_id.to_string(),
                    serde_json::to_string(operation).map_err(io::Error::other)?,
                    plan.map(serde_json::to_string)
                        .transpose()
                        .map_err(io::Error::other)?
                ],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub fn start(
        &mut self,
        request: PruneRequest,
        store: &ControllerStore,
        images: &ImageJobs,
    ) -> io::Result<PruneOperation> {
        match self.get(request.request_id) {
            Ok(operation) if operation.request == request => return Ok(operation),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "prune request ID was already used with a different policy",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        if self.work.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "another cache prune is in progress",
            ));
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

    /// Advance only metadata transitions here; never wait for a filesystem worker.
    pub fn poll(&mut self, images: &mut ImageJobs) -> io::Result<()> {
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
                Err(io::Error::other("cache collection worker stopped"))
            }
        };
        let result = (|| -> io::Result<()> {
            match outcome? {
                Outcome::Prepared(mut prepared) => {
                    prepared.plan.catalog = images.eviction_candidates(&prepared.plan.images)?;
                    let operation = PruneOperation {
                        request: work.request.clone(),
                        state: PruneState::Running {
                            stage: "deleting".to_owned(),
                        },
                    };
                    // The journal precedes catalog eviction and canonical cache unlinks.
                    self.save(&operation, Some(&prepared.plan))?;
                    images.evict(&prepared.plan.catalog)?;
                    let root = self.root.clone();
                    let request = work.request.clone();
                    let request_id = request.request_id;
                    let (sender, receiver) = mpsc::channel();
                    thread::spawn(move || {
                        let result = fault::checkpoint(&root, "prune_planned", request_id)
                            .and_then(|()| delete(&root, prepared))
                            .and_then(|state| {
                                fault::checkpoint(&root, "prune_deleted", request_id)?;
                                Ok(Outcome::Complete(state))
                            });
                        let _ = sender.send(result);
                    });
                    self.work = Some(Work { request, receiver });
                }
                Outcome::Complete(state) => self.save(
                    &PruneOperation {
                        request: work.request.clone(),
                        state,
                    },
                    None,
                )?,
            }
            Ok(())
        })();
        if let Err(error) = result {
            self.save(
                &PruneOperation {
                    request: work.request,
                    state: PruneState::Failed {
                        reason: error.to_string(),
                    },
                },
                None,
            )?;
            return Err(error);
        }
        Ok(())
    }

    /// Resume interrupted unlinks before accepting any new controller mutations.
    /// Independent builders may survive, so recompute protections under the lock.
    pub fn recover(&mut self, store: &ControllerStore, images: &mut ImageJobs) -> io::Result<()> {
        let pending: Vec<(String, Option<String>)> = self
            .connection
            .prepare(
                "SELECT record,plan FROM prunes WHERE
            json_extract(record,'$.state.kind')='running'",
            )
            .map_err(io::Error::other)?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(io::Error::other)?
            .collect::<Result<_, _>>()
            .map_err(io::Error::other)?;
        for (record, previous) in pending {
            let operation: PruneOperation =
                serde_json::from_str(&record).map_err(io::Error::other)?;
            let previous: Option<Plan> = previous
                .map(|plan| serde_json::from_str(&plan))
                .transpose()
                .map_err(io::Error::other)?;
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

fn roots(root: &Path, store: &ControllerStore, images: &ImageJobs, all: bool) -> io::Result<Roots> {
    let mut roots = images.cache_roots(all)?;
    for template in store.templates().map_err(io::Error::other)? {
        if template.state != State::Deleted {
            roots.images.insert(template.image);
        }
    }
    roots
        .images
        .extend(store.management_images().map_err(io::Error::other)?);
    roots
        .images
        .extend(store.workload_images().map_err(io::Error::other)?);
    for instance in store.list().map_err(io::Error::other)? {
        roots.images.insert(instance.spec.image);
    }
    runs::cache_roots(
        root,
        &store.pending_runs().map_err(io::Error::other)?,
        images,
        &mut roots,
    )?;
    sources::cache_roots(root, store, images, &mut roots)?;
    Ok(roots)
}

fn entries(path: &Path) -> io::Result<Vec<fs::DirEntry>> {
    fs::read_dir(path)?.collect()
}

fn prepare(
    root: &Path,
    mut guard: CacheLock,
    mut roots: Roots,
    request_id: RequestId,
) -> io::Result<Prepared> {
    fault::checkpoint(root, "prune_collecting", request_id)?;
    // Configs also protect uncertain/orphan supervisors absent from normal listings.
    for entry in entries(&root.join("attempts"))? {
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
            Err(error) => return Err(error),
        }
    }
    let mut conversions = Vec::new();
    let mut owned = Vec::new();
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
            Err(TryLockError::Error(error)) => return Err(error),
        };
        let record: Option<PreparedRecord> = match host::read_json(&entry.path().join("ready.json"))
        {
            Ok(record) => Some(record),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        if let Some(record) = &record {
            if !image::valid_content_id(&record.id)
                || record
                    .conversion
                    .as_ref()
                    .is_none_or(|value| value.hex() != key)
            {
                return Err(io::Error::other("cached conversion identity is corrupt"));
            }
            if !claimed {
                roots.images.insert(record.id.clone());
            }
        }
        if claimed {
            owned.push((key, record));
            conversions.push(lock);
        }
    }
    // A cache-hit supervisor can finish after the controller captured its roots.
    // It publishes Ready before releasing its conversion lock. Refresh snapshots
    // after claiming those locks, so that handoff cannot lose the last reference.
    roots.images.extend(crate::preparation::snapshot_images(
        root,
        &roots.preparations,
    )?);
    let required = roots.images.clone();
    guard.protect(&mut roots)?;
    for id in &roots.images {
        if !image::valid_content_id(id) {
            return Err(io::Error::other(
                "cache reference has an invalid prepared image ID",
            ));
        }
        let path = root.join("images").join(id).join("prepared.json");
        if !path.try_exists()? && image::record_path(root, id, Runtime::Docker).try_exists()? {
            continue;
        }
        let file = match File::open(&path) {
            Ok(file) => file,
            // A writer's pinned manifest may still be in private staging.
            Err(error) if error.kind() == io::ErrorKind::NotFound && !required.contains(id) => {
                continue;
            }
            Err(error) => return Err(error),
        };
        let mut bytes = Vec::new();
        file.take(64 * 1024 + 1).read_to_end(&mut bytes)?;
        let (objects, _) = image::manifest_requirements(id, &bytes).map_err(io::Error::other)?;
        roots.objects.extend(
            objects
                .into_iter()
                .map(|object| object.digest.hex().to_owned()),
        );
    }
    let candidates = |parent: &str, protected: &HashSet<String>| -> io::Result<Vec<String>> {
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
    };
    let plan = Plan {
        images: candidates("images", &roots.images)?,
        artifacts: candidates("artifacts", &roots.objects)?,
        conversions: owned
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
        _conversions: conversions,
        plan,
    })
}

fn remove_file(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn delete(root: &Path, prepared: Prepared) -> io::Result<PruneState> {
    for key in &prepared.plan.conversions {
        let directory = root.join("conversions").join(key);
        remove_file(&directory.join("ready.json"))?;
        File::open(directory)?.sync_all()?;
        // Never unlink owner.lock: a waiting builder must retain the same inode.
    }
    for id in &prepared.plan.images {
        if let Ok(manifest) = image::container_image(root, id) {
            docker::forget_image(root, &manifest)?;
        }
        match fs::remove_dir_all(root.join("images").join(id)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    File::open(root.join("images"))?.sync_all()?;
    for id in &prepared.plan.artifacts {
        remove_file(&root.join("artifacts").join(id))?;
    }
    File::open(root.join("artifacts"))?.sync_all()?;
    let CacheUsage { used_bytes, .. } = prepared.guard.usage()?;
    Ok(PruneState::Complete {
        images: prepared.plan.removed_images + prepared.plan.images.len(),
        artifacts: prepared.plan.removed_artifacts + prepared.plan.artifacts.len(),
        reclaimed_bytes: prepared.plan.used_before.saturating_sub(used_bytes),
    })
}

#[cfg(test)]
mod tests;
