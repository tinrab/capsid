use std::{
    collections::HashSet,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
    time::Instant,
};

use capsid_artifact::{ArtifactCache, CacheLock, Roots, image};
use capsid_attempt::SupervisorConfig;
use capsid_bundle as bundle;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{FileLock, IgnoreNotFound, StateLayout};
use capsid_image_catalog::PruneJournal;
use capsid_model::{AttemptId, PreparationId, RequestId, api::CacheUsage, template};
use capsid_protocol::{ContentDigest, read_bounded, reason};
use capsid_runtime::docker;
use capsid_store::ControllerStore;
use capsid_supervisor::snapshot;
use serde::{Deserialize, Serialize};

use crate::{PreparedRecord, acquisition};

// Runs pending prunes and, at most every SWEEP_INTERVAL, sweeps unused bundles
// and boot snapshots.
pub fn poll(
    pruner: &mut Controller,
    images: &mut crate::Controller,
    root: &Path,
    store: &ControllerStore,
) -> Result<()> {
    pruner.poll(images)?;
    if pruner
        .bundles_swept
        .is_none_or(|swept| swept.elapsed() >= bundle::SWEEP_INTERVAL)
    {
        pruner.bundles_swept = Some(Instant::now());
        bundle::sweep(root, &bundle::controller_references(store)?)?;
        snapshot::sweep(root)?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PruneRequest {
    pub request_id: RequestId,

    #[serde(default)]
    pub all: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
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

    pub state: State,
}

#[derive(Serialize, Deserialize)]
struct Plan {
    images: Vec<ContentDigest>,
    artifacts: Vec<ContentDigest>,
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
    _conversions: Vec<FileLock>,
    plan: Plan,
}

enum Outcome {
    Prepared(Prepared),
    Complete(State),
}

struct Work {
    request: PruneRequest,
    receiver: Receiver<Result<Outcome>>,
}

pub struct Controller {
    root: PathBuf,
    journal: PruneJournal,
    work: Option<Work>,
    bundles_swept: Option<Instant>,
}

impl Controller {
    pub fn open(root: &Path) -> Result<Self> {
        Ok(Self {
            root: root.to_owned(),
            journal: PruneJournal::open(root)?,
            work: None,
            bundles_swept: None,
        })
    }

    pub fn get(&self, id: RequestId) -> Result<PruneOperation> {
        self.journal
            .get(id)?
            .ok_or_else(|| Error::not_found("cache prune operation not found"))
    }

    fn save(&self, operation: &PruneOperation, plan: Option<&Plan>) -> Result<()> {
        Ok(self
            .journal
            .put(operation.request.request_id, operation, plan)?)
    }

    pub fn start(
        &mut self,
        request: PruneRequest,
        store: &ControllerStore,
        images: &crate::Controller,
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
            state: State::Running {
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

    pub fn poll(&mut self, images: &mut crate::Controller) -> Result<()> {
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
                state: State::Failed {
                    reason: reason::of(&error),
                },
            };
            self.save(&failed, None)?;
            return Err(error);
        }
        Ok(())
    }

    fn advance(
        &mut self,
        images: &mut crate::Controller,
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
            state: State::Running {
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

    pub fn recover(
        &mut self,
        store: &ControllerStore,
        images: &mut crate::Controller,
    ) -> Result<()> {
        let pending: Vec<(PruneOperation, Option<Plan>)> = self.journal.running()?;
        for (operation, previous) in pending {
            let guard = ArtifactCache::open(&self.root).lock()?;
            let mut protected = roots(&self.root, store, images, operation.request.all)?;
            if let Some(previous) = &previous {
                protected
                    .images
                    .extend(images.newer_cache_roots(&previous.catalog)?);
                // Data outside the original plan cannot be collected by its retry.
                for id in cached(&self.root.images())? {
                    if !previous.images.contains(&id) {
                        protected.images.insert(id);
                    }
                }
            }

            let mut prepared = prepare(&self.root, guard, protected, operation.request.request_id)?;
            if let Some(previous) = previous {
                prepared.plan.removed_images = previous.removed_images
                    + previous
                        .images
                        .iter()
                        .filter(|id| !self.root.image(id).exists())
                        .count();
                prepared.plan.removed_artifacts = previous.removed_artifacts
                    + previous
                        .artifacts
                        .iter()
                        .filter(|id| !self.root.artifact(id).exists())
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

fn roots(
    root: &Path,
    store: &ControllerStore,
    images: &crate::Controller,
    all: bool,
) -> Result<Roots> {
    let mut roots = images.cache_roots(all)?;
    for record in store.list_templates()? {
        if record.state != template::State::Deleted {
            roots.images.insert(record.image);
        }
    }

    roots.images.extend(store.list_management_images()?);
    roots.images.extend(store.list_workload_images()?);
    for instance in store.list_instances()? {
        roots.images.insert(instance.spec.image);
    }

    acquisition::cache_roots(root, store, images, &mut roots)?;
    Ok(roots)
}

fn entries(path: &Path) -> Result<Vec<fs::DirEntry>> {
    Ok(fs::read_dir(path)?.collect::<io::Result<_>>()?)
}

// Lists the entries of a cache directory that are named by a content digest.
fn cached(path: &Path) -> Result<Vec<ContentDigest>> {
    Ok(entries(path)?
        .into_iter()
        .filter_map(|entry| {
            entry
                .file_name()
                .to_str()
                .and_then(|name| ContentDigest::from_hex(name).ok())
        })
        .collect())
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
    roots
        .images
        .extend(crate::snapshot_images(root, &roots.preparations)?);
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

        if let Some(config) = capsid_host::read_json_optional::<SupervisorConfig>(
            &entry.path().join("supervisor.json"),
        )? {
            roots.images.insert(config.spec.image);
        }
    }
    Ok(())
}

struct Claims {
    locks: Vec<FileLock>,
    owned: Vec<(String, Option<PreparedRecord>)>,
}

fn claim_conversions(root: &Path, roots: &mut Roots) -> Result<Claims> {
    let mut claims = Claims {
        locks: Vec::new(),
        owned: Vec::new(),
    };
    for entry in entries(&root.conversions())? {
        let Some(key) = entry
            .file_name()
            .to_str()
            .filter(|name| ContentDigest::from_hex(name).is_ok())
            .map(str::to_owned)
        else {
            continue;
        };
        let lock = capsid_host::try_lock_file(&entry.path().join("owner.lock"))?;
        let claimed = lock.is_some();
        let record: Option<PreparedRecord> =
            capsid_host::read_json_optional(&entry.path().join("ready.json"))?;
        if let Some(record) = &record {
            if record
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

        if let Some(lock) = lock {
            claims.owned.push((key, record));
            claims.locks.push(lock);
        }
    }
    Ok(claims)
}

fn protect_manifest_objects(
    root: &Path,
    roots: &mut Roots,
    required: &HashSet<ContentDigest>,
) -> Result<()> {
    for id in &roots.images {
        let path = root.image(id).manifest();
        let file = match File::open(&path) {
            Ok(file) => file,
            // A writer's pinned manifest may still be in private staging.
            Err(error) if error.kind() == io::ErrorKind::NotFound && !required.contains(id) => {
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let bytes = read_bounded(file, image::MAX_MANIFEST_BYTES)?;
        let (objects, _) = image::manifest_requirements(id, &bytes)?;
        roots
            .objects
            .extend(objects.into_iter().map(|object| object.digest));
    }
    Ok(())
}

fn candidates(
    root: &Path,
    parent: &str,
    protected: &HashSet<ContentDigest>,
) -> Result<Vec<ContentDigest>> {
    Ok(cached(&root.join(parent))?
        .into_iter()
        .filter(|id| !protected.contains(id))
        .collect())
}

fn remove_file(path: &Path) -> Result<()> {
    fs::remove_file(path).ignore_not_found()?;
    Ok(())
}

fn delete(root: &Path, prepared: Prepared) -> Result<State> {
    for key in &prepared.plan.conversions {
        let directory = root.conversion(key);
        remove_file(&directory.join("ready.json"))?;
        capsid_host::sync_directory(directory)?;
        // Never unlink owner.lock: a waiting builder must retain the same inode.
    }

    for id in &prepared.plan.images {
        if let Ok(image) = image::container_image(root, id) {
            docker::forget_image(root, id, &image.manifest)?;
        }

        fs::remove_dir_all(root.image(id)).ignore_not_found()?;
    }

    capsid_host::sync_directory(root.images())?;
    for id in &prepared.plan.artifacts {
        remove_file(&root.artifact(id))?;
    }

    capsid_host::sync_directory(root.artifacts())?;
    let CacheUsage { used_bytes, .. } = prepared.guard.usage()?;
    Ok(State::Complete {
        images: prepared.plan.removed_images + prepared.plan.images.len(),
        artifacts: prepared.plan.removed_artifacts + prepared.plan.artifacts.len(),
        reclaimed_bytes: prepared.plan.used_before.saturating_sub(used_bytes),
    })
}

#[cfg(test)]
mod tests;
