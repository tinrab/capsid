use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, Metadata},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use capsid_attempt::SupervisorConfig;
use capsid_core::{IgnoreNotFound, files, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, MANIFEST, StateRoot, StorageLimits};
use capsid_model::{AttemptId, ProjectId, checkpoint::Manifest, project::queue_share};
use capsid_runtime::firecracker::{RESTORE_MACHINE, RESTORE_MEMORY};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::opened;

// Space that a capture or a transfer is about to fill in its directories. The
// lock on its file ends with the process, so a reader can tell a promise that
// nobody keeps any more.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Promise {
    project: ProjectId,

    bytes: u64,

    directories: Vec<PathBuf>,
}

#[derive(Debug)]
pub struct Reservation {
    path: PathBuf,

    _lock: FileLock,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

// What checkpoints take on this host, and what is promised and not yet there.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub stored: u64,

    pub promised: u64,
}

impl Usage {
    pub fn total(self) -> u64 {
        self.stored.saturating_add(self.promised)
    }

    fn add(&mut self, other: Self) {
        self.stored = self.stored.saturating_add(other.stored);
        self.promised = self.promised.saturating_add(other.promised);
    }
}

#[derive(Default)]
struct Ledger {
    all: Usage,

    projects: BTreeMap<ProjectId, Usage>,

    // A file linked into several places counts where it is seen first.
    seen: BTreeSet<(u64, u64)>,
}

impl Ledger {
    fn read(root: &StateRoot) -> Result<Self> {
        let mut ledger = Self::default();
        let mut promised = BTreeSet::new();
        for promise in promises(root)? {
            let mut stored = 0_u64;
            for directory in promise.directories {
                stored = stored.saturating_add(ledger.measure(&directory)?.stored);
                promised.insert(directory);
            }

            ledger.charge(
                Some(promise.project),
                Usage {
                    stored,
                    promised: promise.bytes.saturating_sub(stored),
                },
            );
        }

        // Opened copies come first, so a restore's link to one counts there.
        let mut directories = capsid_host::sorted_entries(&root.opened())?;
        directories.extend(capsid_host::sorted_entries(&root.checkpoints())?);
        for directory in directories {
            // A sweep may remove one while this counts.
            let present = fs::symlink_metadata(&directory).ignore_not_found()?;
            if promised.contains(&directory) || !present.is_some_and(|found| found.is_dir()) {
                continue;
            }

            let mut usage = ledger.measure(&directory)?;
            let staging = directory
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with('.'));
            // Only a transfer that is under way still fills its holes.
            if !staging {
                usage.promised = 0;
            }

            let manifest: Option<Manifest> =
                capsid_host::read_json_optional(&directory.join(MANIFEST))?;
            ledger.charge(manifest.map(|manifest| manifest.project), usage);
        }

        ledger.read_attempts(root)?;
        Ok(ledger)
    }

    // An attempt keeps the memory it was restored from, and the files that its next
    // checkpoint shares with, after their checkpoint is gone.
    fn read_attempts(&mut self, root: &StateRoot) -> Result<()> {
        for (id, _) in
            capsid_host::named_entries::<AttemptId>(&root.attempts(), capsid_host::Entries::Skip)?
        {
            let Some(config) = SupervisorConfig::load(root, id).ignore_not_found()? else {
                continue;
            };
            let mut usage = self.measure(&root.attempt(id).baseline())?;
            usage.promised = 0;
            // A start from a boot snapshot links its memory, which has a budget
            // of its own.
            let restored: &[_] = match config.restore {
                Some(_) => &[RESTORE_MEMORY, RESTORE_MACHINE],
                None => &[],
            };
            let vm = capsid_runtime::directory(root, &config.launch());
            for name in restored {
                if let Some(metadata) = fs::symlink_metadata(vm.join(name)).ignore_not_found()? {
                    usage.stored = usage.stored.saturating_add(self.file(&metadata).stored);
                }
            }

            self.charge(Some(config.project), usage);
        }
        Ok(())
    }

    fn measure(&mut self, directory: &Path) -> Result<Usage> {
        let mut usage = Usage::default();
        let Some(entries) = fs::read_dir(directory).ignore_not_found()? else {
            return Ok(usage);
        };
        for entry in entries {
            if let Some(metadata) = fs::symlink_metadata(entry?.path()).ignore_not_found()? {
                usage.add(self.file(&metadata));
            }
        }
        Ok(usage)
    }

    fn file(&mut self, metadata: &Metadata) -> Usage {
        if !metadata.is_file() || !self.seen.insert((metadata.dev(), metadata.ino())) {
            return Usage::default();
        }

        let stored = capsid_host::allocated(metadata);
        Usage {
            stored,
            promised: metadata.len().saturating_sub(stored),
        }
    }

    fn charge(&mut self, project: Option<ProjectId>, usage: Usage) {
        self.all.add(usage);
        if let Some(project) = project {
            self.projects.entry(project).or_default().add(usage);
        }
    }
}

fn promises(root: &StateRoot) -> Result<Vec<Promise>> {
    let mut promises = Vec::new();
    for path in capsid_host::sorted_entries(&root.checkpoint_promises())? {
        if capsid_host::try_lock_file(&path)?.is_some() {
            fs::remove_file(&path).ignore_not_found()?;
            continue;
        }

        promises.extend(capsid_host::read_json_optional::<Promise>(&path)?);
    }
    Ok(promises)
}

// What checkpoints may take on this host, and what of it is free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Room {
    pub total: u64,

    pub free: u64,
}

pub fn room(root: &StateRoot) -> Result<Room> {
    let _lock = capsid_host::lock_file(&root.checkpoint_lock())?;
    let all = Ledger::read(root)?.all;
    let limits = StorageLimits::load(root)?;
    Ok(Room {
        total: limits.checkpoint_bytes,
        free: budget(limits, all).min(disk(limits, all)),
    })
}

fn budget(limits: StorageLimits, all: Usage) -> u64 {
    limits.checkpoint_bytes.saturating_sub(all.total())
}

fn disk(limits: StorageLimits, all: Usage) -> u64 {
    limits
        .available_bytes
        .saturating_sub(all.promised)
        .saturating_sub(limits.headroom_bytes)
}

// Promises `bytes` to a capture or a transfer that fills `directories`, or
// refuses with what is free.
pub fn reserve(
    root: &StateRoot,
    project: ProjectId,
    bytes: u64,
    directories: Vec<PathBuf>,
) -> Result<Reservation> {
    files::private_directory(&root.checkpoints())?;
    files::private_directory(&root.checkpoint_promises())?;
    let _lock = capsid_host::lock_file(&root.checkpoint_lock())?;
    let limits = StorageLimits::load(root)?;
    let admitted = |ledger: &Ledger| {
        let held = ledger.projects.get(&project).copied().unwrap_or_default();
        check(limits, ledger.all, project, held, bytes)
    };
    // Opened copies that no sandbox maps only save the next restore some work.
    if admitted(&Ledger::read(root)?).is_err() {
        opened::evict_unused(root)?;
    }

    admitted(&Ledger::read(root)?)?;

    let path = root.checkpoint_promises().join(Uuid::new_v4().to_string());
    let lock = capsid_host::lock_file(&path)?;
    serde_json::to_writer(
        &*lock,
        &Promise {
            project,
            bytes,
            directories,
        },
    )?;
    Ok(Reservation { path, _lock: lock })
}

fn check(
    limits: StorageLimits,
    all: Usage,
    project: ProjectId,
    held: Usage,
    bytes: u64,
) -> Result<()> {
    let refuse = |free: u64, of: &str| {
        Err(Error::storage_full(format!(
            "the checkpoint needs {} MiB, and {} MiB are free {of}",
            bytes.div_ceil(MIB),
            free / MIB
        )))
    };
    let budget = budget(limits, all);
    if bytes > budget {
        return refuse(budget, "in this host's checkpoint storage");
    }

    let share = queue_share(limits.checkpoint_bytes);
    if project != ProjectId::DEFAULT && held.total().saturating_add(bytes) > share {
        return refuse(
            share.saturating_sub(held.total()),
            "in this project's share of the host's checkpoint storage",
        );
    }

    let disk = disk(limits, all);
    if bytes > disk {
        return refuse(disk, "on the host's disk above its headroom");
    }
    Ok(())
}
