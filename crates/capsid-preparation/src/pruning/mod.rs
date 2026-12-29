use std::{
    collections::HashSet,
    fs::{self, File},
    io,
    path::Path,
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
};

use capsid_artifact::{ArtifactCache, CacheLock, Roots, Usage, image};
use capsid_attempt::SupervisorConfig;
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{Entries, FileLock, StateRoot};
use capsid_image_catalog::PruneJournal;
use capsid_model::{
    AttemptId, PreparationId, RequestId,
    image::{
        ConversionKey, PreparedRecord,
        prune::{PruneOperation, PruneRequest, Stage, State},
    },
    pool,
    time::UnixMillis,
};
use capsid_protocol::{ContentDigest, HexDigest, read_bounded, reason};
use capsid_runtime::docker;
use capsid_store::ControllerStore;
use serde::{Deserialize, Serialize};

use crate::{
    Controller, acquisition,
    builds::snapshot_images,
    cache::{OWNER_LOCK, READY_RECORD},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    images: Vec<ContentDigest>,

    artifacts: Vec<ContentDigest>,

    conversions: Vec<ConversionKey>,

    used_before: u64,

    catalog: Vec<PreparationId>,

    removed_images: usize,

    removed_artifacts: usize,
}

impl Plan {
    // Takes the place of a plan that was cut short: collects only what that
    // one named, and counts what it already removed.
    fn resume(&mut self, previous: Self, root: &StateRoot) -> Result<()> {
        self.removed_images = previous.removed_images;
        for id in &previous.images {
            if !root.image(id).try_exists()? {
                self.removed_images += 1;
            }
        }

        self.removed_artifacts = previous.removed_artifacts;
        for id in &previous.artifacts {
            if !root.artifact(id).try_exists()? {
                self.removed_artifacts += 1;
            }
        }

        self.images.retain(|id| previous.images.contains(id));
        self.artifacts.retain(|id| previous.artifacts.contains(id));
        self.conversions
            .retain(|key| previous.conversions.contains(key));
        self.used_before = previous.used_before;
        Ok(())
    }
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

pub struct Pruner {
    root: StateRoot,

    journal: PruneJournal,

    work: Option<Work>,
}

impl Pruner {
    pub fn open(root: &StateRoot) -> Result<Self> {
        Ok(Self {
            root: root.to_owned(),
            journal: PruneJournal::open(root)?,
            work: None,
        })
    }

    pub fn find(&self, id: RequestId) -> Result<PruneOperation> {
        self.journal
            .get_prune(id)?
            .ok_or_else(|| Error::not_found("cache prune operation not found"))
    }

    fn save(&self, operation: &PruneOperation, plan: Option<&Plan>) -> Result<()> {
        Ok(self
            .journal
            .put_prune(operation.request.request_id, operation, plan)?)
    }

    pub fn start(
        &mut self,
        request: PruneRequest,
        store: &ControllerStore,
        images: &Controller,
    ) -> Result<PruneOperation> {
        if let Some(operation) = self
            .journal
            .get_prune::<PruneOperation>(request.request_id)?
        {
            if operation.request != request {
                return Err(Error::conflict(
                    "prune request ID was already used with a different policy",
                ));
            }
            return Ok(operation);
        }

        if self.work.is_some() {
            return Err(Error::busy("another cache prune is in progress"));
        }

        let guard = ArtifactCache::open(&self.root).try_lock()?;
        let roots = roots(&self.root, store, images, request.all)?;
        let operation = PruneOperation {
            request: request.clone(),
            state: State::Running {
                stage: Stage::Planning,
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

    pub(crate) fn sweep(&mut self, now: UnixMillis) -> Result<()> {
        Ok(self.journal.sweep(now)?)
    }

    pub fn poll(&mut self, images: &mut Controller) -> Result<()> {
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
        images: &mut Controller,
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
                stage: Stage::Deleting,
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

    pub fn recover(&mut self, store: &ControllerStore, images: &mut Controller) -> Result<()> {
        let pending: Vec<(PruneOperation, Option<Plan>)> = self.journal.list_running_prunes()?;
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
                prepared.plan.resume(previous, &self.root)?;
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

// Everything a prune must keep: what the catalog, its pulls, the controller's
// records, and pending acquisitions still use.
fn roots(
    root: &StateRoot,
    store: &ControllerStore,
    images: &Controller,
    all: bool,
) -> Result<Roots> {
    let mut roots = Roots::default();
    images.protect(all, &mut roots)?;
    // Pools, functions, and durable classes start their sandboxes from images they never
    // pull again.
    for record in store.list_pools()? {
        if record.state != pool::State::Removed {
            roots.images.insert(record.sandbox.image);
        }
    }

    for revision in store.list_function_revisions()? {
        roots.images.insert(revision.sandbox.image);
    }

    for sandbox in store
        .list_durable_classes()?
        .into_iter()
        .filter_map(|class| class.sandbox)
    {
        roots.images.insert(sandbox.image);
    }

    roots.images.extend(store.list_workload_images()?);
    for instance in store.list_all_instances()? {
        roots.images.insert(instance.spec.image);
    }

    acquisition::protect(root, store, images, &mut roots)?;
    Ok(roots)
}

// Lists the entries of a cache directory that are named by a content digest.
fn cached(path: &Path) -> Result<Vec<ContentDigest>> {
    Ok(
        capsid_host::named_entries::<HexDigest>(path, Entries::Skip)?
            .into_iter()
            .map(|(HexDigest(digest), _)| digest)
            .collect(),
    )
}

fn prepare(
    root: &StateRoot,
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
        .extend(snapshot_images(root, &roots.preparations)?);
    let required = roots.images.clone();
    guard.protect(&mut roots)?;
    protect_manifest_objects(root, &mut roots, &required)?;
    let plan = Plan {
        images: candidates(&root.images(), &roots.images)?,
        artifacts: candidates(&root.artifacts(), &roots.objects)?,
        conversions: claims
            .owned
            .into_iter()
            .flatten()
            .filter(|record| !roots.images.contains(&record.id))
            .filter_map(|record| record.conversion)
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
fn protect_supervisor_images(root: &StateRoot, roots: &mut Roots) -> Result<()> {
    // A host without a worker has no attempts.
    if !root.attempts().try_exists()? {
        return Ok(());
    }

    for (attempt, _) in capsid_host::named_entries::<AttemptId>(&root.attempts(), Entries::Skip)? {
        if let Some(config) = SupervisorConfig::load(root, attempt).ignore_not_found()? {
            roots.images.insert(config.spec.image);
        }
    }
    Ok(())
}

struct Claims {
    locks: Vec<FileLock>,

    owned: Vec<Option<PreparedRecord>>,
}

fn claim_conversions(root: &StateRoot, roots: &mut Roots) -> Result<Claims> {
    let mut claims = Claims {
        locks: Vec::new(),
        owned: Vec::new(),
    };
    for (HexDigest(key), directory) in
        capsid_host::named_entries(&root.conversions(), Entries::Skip)?
    {
        let lock = capsid_host::try_lock_file(&directory.join(OWNER_LOCK))?;
        let claimed = lock.is_some();
        let record: Option<PreparedRecord> =
            capsid_host::read_json_optional(&directory.join(READY_RECORD))?;
        if let Some(record) = &record {
            if record
                .conversion
                .as_ref()
                .is_none_or(|value| value.hex() != key.hex())
            {
                return Err(Error::corrupt("cached conversion identity is corrupt"));
            }

            if !claimed {
                roots.images.insert(record.id.clone());
            }
        }

        if let Some(lock) = lock {
            claims.owned.push(record);
            claims.locks.push(lock);
        }
    }
    Ok(claims)
}

fn protect_manifest_objects(
    root: &StateRoot,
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

fn candidates(directory: &Path, protected: &HashSet<ContentDigest>) -> Result<Vec<ContentDigest>> {
    Ok(cached(directory)?
        .into_iter()
        .filter(|id| !protected.contains(id))
        .collect())
}

fn remove_file(path: &Path) -> Result<()> {
    fs::remove_file(path).ignore_not_found()?;
    Ok(())
}

fn delete(root: &StateRoot, prepared: Prepared) -> Result<State> {
    for key in &prepared.plan.conversions {
        let directory = root.conversion(key);
        remove_file(&directory.join(READY_RECORD))?;
        capsid_host::sync_directory(directory)?;
        // Never unlink OWNER_LOCK: a waiting builder must retain the same inode.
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
    let Usage { used_bytes, .. } = prepared.guard.usage()?;
    Ok(State::Complete {
        images: prepared.plan.removed_images + prepared.plan.images.len(),
        artifacts: prepared.plan.removed_artifacts + prepared.plan.artifacts.len(),
        reclaimed_bytes: prepared.plan.used_before.saturating_sub(used_bytes),
    })
}

#[cfg(test)]
mod tests;
