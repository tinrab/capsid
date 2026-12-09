use std::{
    fs::{self, File},
    io::Write,
    path::Path,
    process::{Command, Stdio},
    str::FromStr,
    time::{Duration, Instant},
};

use capsid_attempt::ProcessState;
use capsid_core::{
    procfs::{self, Meminfo},
    units::mib,
};
use capsid_error::{Error, Result};
use capsid_host::{PreparationDir, StateLayout, systemd};
use capsid_model::{
    AttemptId, PreparationId, RuntimeMode,
    image::{Preparation, Stage, State},
    worker::CleanupState,
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::{ContentDigest, image::FailureCategory};
use capsid_task::{Invocation, Task};

use crate::{
    Controller,
    executor::{self, Config, ExecutionState, FormatterState, Snapshot},
    guard::{self, Observation, Outcome},
};

const LAUNCH_RETRY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) const BUILDER_GUEST_MIB: u64 = 1024;

pub(crate) const BUILDER_VCPUS: u64 = 2;

// The guest's memory plus the VMM's own.
const BUILDER_MEMORY_MIB: u64 = BUILDER_GUEST_MIB + 128;

// Scratch space a builder may fill beyond its input, output, and boot files.
const BUILDER_SCRATCH_MIB: u64 = 2048;

const INPUT_DISK_SLACK_MIB: u64 = 16;

const MIN_INPUT_DISK_MIB: u64 = 32;

const DEFAULT_BUILDERS: u8 = 2;

const MAX_BUILDERS: u8 = 4;

#[derive(Debug, Clone, Copy)]
pub struct BuilderConcurrency(u8);

impl Default for BuilderConcurrency {
    fn default() -> Self {
        Self(DEFAULT_BUILDERS)
    }
}

impl FromStr for BuilderConcurrency {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        match value.parse::<u8>() {
            Ok(limit @ 1..=MAX_BUILDERS) => Ok(Self(limit)),
            _ => Err(Error::invalid(format!(
                "builder concurrency must be 1..={MAX_BUILDERS}"
            ))),
        }
    }
}

impl Controller {
    pub fn reservations(&self) -> Result<Reservations> {
        self.jobs()?
            .iter()
            .filter(|job| matches!(job.state, State::Preparing { .. } | State::Unknown { .. }))
            .try_fold(Reservations::default(), |reserved, job| {
                let config: Config =
                    capsid_host::read_json(&self.root.preparation(job.id).config())?;
                Ok(reserved
                    + Reservations {
                        memory_mib: BUILDER_MEMORY_MIB,
                        disk_bytes: disk_reservation(&self.root, &config)?,
                    })
            })
    }

    pub fn reconcile(&mut self, shared: Reservations) -> Result<()> {
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let jobs = self.jobs()?;
        self.launches.retain(|id, _| {
            jobs.iter()
                .any(|job| job.id == *id && matches!(job.state, State::Preparing { .. }))
        });
        for mut job in jobs {
            if job.cleanup == CleanupState::ResourcesRemoved {
                continue;
            }

            let directory = self.root.preparation(job.id);
            if let Some(observation) = guard::observe(&self.root, job.id, job.attempt, &self.boot)?
            {
                observe_guard(&mut job, observation);
                self.save(&job)?;
            } else if let Some(snapshot) =
                capsid_host::read_json_optional::<Snapshot>(&directory.status())?
            {
                let settled = self.observe_unguarded(&mut job, &directory, snapshot)?;
                self.save(&job)?;
                if !settled {
                    continue;
                }
            }

            if job.cleanup == CleanupState::TerminationConfirmed {
                self.remove_resources(&mut job, &directory)?;
            } else if !directory.status().exists()
                && !directory.guard().exists()
                && matches!(job.state, State::Preparing { .. })
            {
                self.launch(&job)?;
            } else if matches!(job.state, State::Queued) {
                self.start(&mut job, &directory, shared)?;
            }
        }
        Ok(())
    }

    // Reads a preparation whose guard record is gone. Returns false while
    // formatter termination is unconfirmed, which leaves its resources alone.
    fn observe_unguarded(
        &self,
        job: &mut Preparation,
        directory: &PreparationDir,
        mut snapshot: Snapshot,
    ) -> Result<bool> {
        if snapshot.id != job.id || snapshot.attempt != job.attempt {
            return Err(Error::internal("builder snapshot identity does not match"));
        }

        let current = snapshot.host_boot_id == self.boot;
        let supervisor_live = current && capsid_host::process_is_live(&snapshot.supervisor)?;
        if current && !supervisor_live {
            let final_snapshot: Snapshot = capsid_host::read_json(&directory.status())?;
            if final_snapshot.id != job.id
                || final_snapshot.attempt != job.attempt
                || final_snapshot.supervisor != snapshot.supervisor
                || final_snapshot.host_boot_id != snapshot.host_boot_id
            {
                return Err(Error::internal("builder snapshot changed owners"));
            }

            snapshot = final_snapshot;
            job.resolution = snapshot.resolution.clone();
            if let Some(reason) = formatter_unconfirmed(&snapshot.formatter)? {
                job.state = State::Unknown {
                    reason: reason.to_owned(),
                };
                return Ok(false);
            }
        }

        job.resolution = snapshot.resolution.clone();
        let interrupted = |reason: &str| State::Failed {
            category: FailureCategory::Interrupted,
            reason: reason.to_owned(),
        };
        if supervisor_live {
            job.state = State::Preparing {
                stage: match &snapshot.state {
                    ExecutionState::Preparing { stage } => *stage,
                    _ => Stage::Publishing,
                },
            };
        } else if matches!(snapshot.runtime, ProcessState::Exited { .. }) {
            job.state = terminal_state(Some(&snapshot));
            job.cleanup = CleanupState::TerminationConfirmed;
        } else if !current {
            job.state = interrupted("host reboot interrupted image preparation");
            job.cleanup = CleanupState::TerminationConfirmed;
        } else if let ProcessState::Running { process } = &snapshot.runtime {
            capsid_host::terminate_process(process)?;
            if !capsid_host::process_is_live(process)? {
                job.state =
                    interrupted("builder supervisor disappeared; its recorded VMM was terminated");
                job.cleanup = CleanupState::TerminationConfirmed;
            }
        } else if matches!(snapshot.runtime, ProcessState::NotStarted) {
            job.state = interrupted(
                "builder supervisor disappeared before VMM startup; its formatter has terminated",
            );
            job.cleanup = CleanupState::TerminationConfirmed;
        } else {
            job.state = State::Unknown {
                reason: "builder supervisor disappeared without an authoritative VMM spawn result"
                    .to_owned(),
            };
        }
        Ok(true)
    }

    fn remove_resources(
        &mut self,
        job: &mut Preparation,
        directory: &PreparationDir,
    ) -> Result<()> {
        let config: Config = capsid_host::read_json(&directory.config())?;
        if config.mode == RuntimeMode::Jailed && systemd::cgroup_directory(config.attempt).exists()
        {
            return Ok(());
        }

        let vm = if config.mode == RuntimeMode::Jailed {
            self.root.jail(config.attempt)
        } else {
            executor::runtime_dir(&self.root, &config)
        };
        for path in [vm, directory.input()] {
            if path.exists() {
                fs::remove_dir_all(path)?;
            }
        }

        capsid_host::sync_directory(directory)?;
        job.cleanup = CleanupState::ResourcesRemoved;
        self.save(job)
    }

    fn start(
        &mut self,
        job: &mut Preparation,
        directory: &PreparationDir,
        shared: Reservations,
    ) -> Result<()> {
        let builders = self.reservations()?;
        if builders.memory_mib >= u64::from(self.concurrency.0) * BUILDER_MEMORY_MIB
            || !admitted(
                &self.root,
                shared,
                builders,
                &capsid_host::read_json::<Config>(&directory.config())?,
            )?
        {
            return Ok(());
        }

        job.state = State::Preparing {
            stage: Stage::Starting,
        };
        self.save(job)?;
        self.launch(job)
    }

    fn launch(&mut self, job: &Preparation) -> Result<()> {
        let now = Instant::now();
        if self
            .launches
            .get(&job.id)
            .is_some_and(|last| now.duration_since(*last) < LAUNCH_RETRY_INTERVAL)
        {
            return Ok(());
        }

        self.launches.insert(job.id, now);
        let directory = self.root.preparation(job.id);
        if !directory.launch_intent().exists() {
            let mut file = File::options()
                .write(true)
                .create_new(true)
                .open(directory.launch_intent())?;
            file.write_all(
                b"Supervisor must durably claim this image preparation before creating a VMM.\n",
            )?;
            file.sync_all()?;
            capsid_host::sync_directory(&directory)?;
        }

        let mut command = if self.mode == RuntimeMode::Jailed {
            systemd::run_command(
                job.attempt,
                BUILDER_MEMORY_MIB,
                BUILDER_VCPUS,
                &self.drivers.executable,
            )
        } else {
            Command::new(&self.drivers.executable)
        };
        command
            .args(Invocation::new(&self.root, Task::PrepareImage { id: job.id }).args())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if self.mode == RuntimeMode::Jailed {
            if !command.status()?.success() {
                return Err(Error::internal(
                    "could not launch image preparation service",
                ));
            }
        } else {
            self.children.push(command.spawn()?);
        }
        Ok(())
    }
}

fn terminal_state(snapshot: Option<&Snapshot>) -> State {
    match snapshot.map(|snapshot| &snapshot.state) {
        Some(ExecutionState::Ready { image, cache_hit }) => State::Ready {
            image: image.clone(),
            cache_hit: *cache_hit,
        },
        Some(ExecutionState::Failed { reason, category }) => State::Failed {
            reason: reason.clone(),
            category: *category,
        },
        _ => State::Failed {
            category: FailureCategory::Interrupted,
            reason: "builder exited without a result".to_owned(),
        },
    }
}

// The images that finished builders recorded, which a prune must keep even
// before the catalog has observed them.
pub(crate) fn snapshot_images(
    root: &Path,
    jobs: &[(PreparationId, AttemptId)],
) -> Result<Vec<ContentDigest>> {
    let mut images = Vec::new();
    for (id, attempt) in jobs {
        let path = root.preparation(*id).status();
        let Some(snapshot) = capsid_host::read_json_optional::<Snapshot>(&path)? else {
            continue;
        };
        if snapshot.id != *id || snapshot.attempt != *attempt {
            return Err(Error::internal("builder snapshot identity does not match"));
        }
        if let ExecutionState::Ready { image, .. } = snapshot.state {
            images.push(image.id);
        }
    }
    Ok(images)
}

fn admitted(
    root: &Path,
    shared: Reservations,
    builders: Reservations,
    config: &Config,
) -> Result<bool> {
    let Meminfo {
        total_mib: total_memory,
        available_mib: available_memory,
    } = procfs::meminfo()?;
    Ok(
        (shared + builders).fits_memory(total_memory, BUILDER_MEMORY_MIB)
            && builders.fits_memory(available_memory, BUILDER_MEMORY_MIB)
            && (shared + builders).fits_disk(
                capsid_host::available_disk_bytes(root)?,
                disk_reservation(root, config)?,
            ),
    )
}

fn disk_reservation(root: &Path, config: &Config) -> Result<u64> {
    let archive = root.artifact(&config.request.archive).metadata()?.len();
    let input_disk = mib(archive
        .div_ceil(mib(1))
        .saturating_add(INPUT_DISK_SLACK_MIB)
        .max(MIN_INPUT_DISK_MIB));
    Ok(mib(BUILDER_SCRATCH_MIB)
        + archive
        + input_disk
        + 2 * config.assets.kernel.size_bytes
        + config.assets.builder.size_bytes
        + config.assets.runtime.size_bytes)
}

fn observe_guard(job: &mut Preparation, observation: Observation) {
    let (snapshot, state, terminated) = match observation {
        Observation::Active { snapshot } => {
            let stage = match snapshot.as_ref().map(|snapshot| &snapshot.state) {
                Some(ExecutionState::Preparing { stage }) => *stage,
                Some(ExecutionState::Ready { .. }) => Stage::Publishing,
                Some(ExecutionState::Failed { .. }) => Stage::Stopping,
                None => Stage::Starting,
            };
            (snapshot, State::Preparing { stage }, false)
        }
        Observation::Terminated { snapshot, outcome } => {
            let state = match outcome {
                Outcome::WorkerFinished { .. } => terminal_state(snapshot.as_ref()),
                Outcome::Failed { failure } => State::Failed {
                    reason: failure.reason,
                    category: failure.category,
                },
            };
            (snapshot, state, true)
        }
        Observation::Unknown { snapshot, reason } => (snapshot, State::Unknown { reason }, false),
    };
    if let Some(snapshot) = snapshot {
        job.resolution = snapshot.resolution;
    }

    job.state = state;
    if terminated {
        job.cleanup = CleanupState::TerminationConfirmed;
    }
}

// A formatter left behind by a lost supervisor must be confirmed dead before
// the preparation can settle.
fn formatter_unconfirmed(formatter: &FormatterState) -> Result<Option<&'static str>> {
    match formatter {
        FormatterState::Running { process } => {
            capsid_host::terminate_process(process)?;
            Ok(capsid_host::process_is_live(process)?
                .then_some("builder formatter termination remains unconfirmed"))
        }
        FormatterState::Starting => Ok(Some(
            "builder supervisor disappeared without an authoritative formatter spawn result",
        )),
        FormatterState::NotStarted | FormatterState::Exited { .. } => Ok(None),
    }
}
