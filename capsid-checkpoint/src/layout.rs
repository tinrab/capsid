use std::{fs, io, path::PathBuf};

use capsid_attempt::SupervisorConfig;
use capsid_core::{IgnoreNotFound as _, files};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{RuntimeMode, checkpoint::Attached};
use capsid_runtime::{
    RuntimeConfig,
    firecracker::{
        CHECKPOINT_STAGE, RESTORE_MACHINE, RESTORE_MEMORY, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY,
    },
    gvisor::{STATE_FILES, Sandbox},
};

const VM_FILES: [&str; 2] = [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE];

// Where an attempt's runtime writes its sandbox's memory and state, and from
// where it loads them. No guest can reach any of it.
pub struct Layout {
    // The files that a restore loads, by their names in a checkpoint.
    pub(crate) loaded: Vec<(&'static str, PathBuf)>,

    // Their directory, if it holds nothing else. The launcher of a gVisor
    // sandbox restores one that has it.
    restored: Option<PathBuf>,

    pub(crate) stage: PathBuf,

    // For what a restore only holds for a while.
    pub(crate) directory: PathBuf,

    // Whether the runtime opens its files as nobody.
    pub(crate) nobody: bool,
}

impl Layout {
    pub fn of(root: &StateRoot, config: &SupervisorConfig) -> Result<Self> {
        let launch = config.launch();
        match &config.runtime {
            RuntimeConfig::Firecracker(_) => Ok(Self::of_vm(
                capsid_runtime::directory(root, &launch),
                config.mode,
            )),
            RuntimeConfig::Gvisor(settings) => {
                let sandbox = Sandbox::of(root, &launch, settings);
                let restored = sandbox.restored();
                Ok(Self {
                    loaded: STATE_FILES
                        .into_iter()
                        .map(|name| (name, restored.join(name)))
                        .collect(),
                    restored: Some(restored),
                    stage: sandbox.saved(),
                    directory: sandbox.directory,
                    nobody: false,
                })
            }
            RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => Err(cannot_save()),
        }
    }

    pub(crate) fn of_vm(vm: PathBuf, mode: RuntimeMode) -> Self {
        Self {
            loaded: vec![
                (SNAPSHOT_MEMORY, vm.join(RESTORE_MEMORY)),
                (SNAPSHOT_MACHINE, vm.join(RESTORE_MACHINE)),
            ],
            restored: None,
            stage: vm.join(CHECKPOINT_STAGE),
            directory: vm,
            nobody: mode == RuntimeMode::Jailed,
        }
    }

    // Makes the directory of what a restore loads.
    pub(crate) fn create(&self) -> io::Result<()> {
        self.restored
            .as_deref()
            .map_or(Ok(()), files::private_directory)
    }

    // Removes what a restore loads. A sandbox that shares a snapshot's files
    // has a link in place of the directory, and only that goes.
    pub fn discard_loaded(&self) -> io::Result<()> {
        if let Some(restored) = &self.restored {
            fs::remove_dir_all(restored).ignore_not_found()?;
            return Ok(());
        }

        for (_, path) in &self.loaded {
            fs::remove_file(path).ignore_not_found()?;
        }
        Ok(())
    }
}

pub(crate) fn cannot_save() -> Error {
    Error::unsupported("only Firecracker and gVisor can save a sandbox")
}

// The names of a checkpoint's files for the memory and the state, the memory's
// first.
pub(crate) fn memory_files(attached: &Attached) -> &'static [&'static str] {
    match attached {
        Attached::Firecracker { .. } => &VM_FILES,
        Attached::Gvisor => &STATE_FILES,
    }
}

// The same for whichever runtime they are of.
pub(crate) fn every_memory_file() -> impl Iterator<Item = &'static str> {
    VM_FILES.into_iter().chain(STATE_FILES)
}
