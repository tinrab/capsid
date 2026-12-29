use std::{
    fs,
    str::FromStr,
    time::{Duration, Instant},
};

use capsid_attempt::ProcessState;
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{PreparationDir, StateRoot, systemd::UnitLimits};
use capsid_model::{
    AttemptId, PreparationId, Runtime, RuntimeMode,
    image::{Preparation, Stage, State},
    worker::CleanupState,
};
use capsid_placement::reservation::{Reservations, Room};
use capsid_protocol::{ContentDigest, image::FailureCategory};
use capsid_task::{Invocation, Placement, Task, spawn_helper};

use crate::{
    Controller,
    executor::{self, Config, Disks, ExecutionState, Snapshot},
    guard::{self, Observation, Outcome},
};

const BUILDER_TASKS: u64 = 64;

const LAUNCH_RETRY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) const BUILDER_GUEST_MIB: u64 = 1024;

pub(crate) const BUILDER_VCPUS: u64 = 2;

// The guest's memory plus the VMM's own.
const BUILDER_MEMORY_MIB: u64 = BUILDER_GUEST_MIB + 128;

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
                let config = Config::load(&self.root, job.id)?;
                Ok(reserved
                    + Reservations {
                        memory_mib: BUILDER_MEMORY_MIB,
                        disk_bytes: disk_reservation(&self.root, &config)?,
                        ..Reservations::default()
                    })
            })
    }

    // `shared` is what the host holds besides, and `room` what it has for all.
    pub fn reconcile(&mut self, shared: Reservations, room: Room) -> Result<()> {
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
            } else if let Some(snapshot) = Snapshot::load(&self.root, job.id, job.attempt)? {
                let settled = self.observe_unguarded(&mut job, snapshot)?;
                self.save(&job)?;
                if !settled {
                    continue;
                }
            }

            if job.cleanup == CleanupState::TerminationConfirmed {
                self.remove_resources(&mut job, &directory)?;
            } else if !directory.status().try_exists()?
                && !directory.guard().try_exists()?
                && matches!(job.state, State::Preparing { .. })
            {
                self.launch(&job)?;
            } else if matches!(job.state, State::Queued) {
                self.start(&mut job, shared, room)?;
            }
        }

        self.catalog.move_names()?;
        Ok(())
    }

    // Reads a preparation whose guard record is gone. Returns false while
    // formatter termination is unconfirmed, which leaves its resources alone.
    fn observe_unguarded(&self, job: &mut Preparation, mut snapshot: Snapshot) -> Result<bool> {
        let supervisor_live = snapshot.supervisor.is_live(&self.boot)?;
        if snapshot.supervisor.boot == self.boot && !supervisor_live {
            // A dead writer publishes nothing more, so this one is its last.
            snapshot = Snapshot::load(&self.root, job.id, job.attempt)?
                .filter(|last| last.supervisor == snapshot.supervisor)
                .ok_or_else(|| Error::corrupt("the preparation snapshot changed owners"))?;
            job.resolution.clone_from(&snapshot.resolution);
            if let Some(reason) = formatter_unconfirmed(&snapshot.formatter)? {
                job.state = State::Unknown {
                    reason: reason.to_owned(),
                };
                return Ok(false);
            }
        }

        job.resolution.clone_from(&snapshot.resolution);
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
        } else if snapshot.supervisor.boot != self.boot {
            job.state = interrupted("host reboot interrupted image preparation");
            job.cleanup = CleanupState::TerminationConfirmed;
        } else if let ProcessState::Running { process } = &snapshot.runtime {
            if capsid_host::terminate_and_confirm(process, Duration::ZERO)? {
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

    fn remove_resources(&self, job: &mut Preparation, directory: &PreparationDir) -> Result<()> {
        let config = Config::load(&self.root, job.id)?;
        if let Some(units) = &self.drivers.systemd
            && units.cgroup_directory(config.attempt).try_exists()?
        {
            return Ok(());
        }

        let vm = if config.mode == RuntimeMode::Jailed {
            self.root.jail(config.attempt)
        } else {
            executor::runtime_dir(&self.root, &config)
        };
        for path in [vm, directory.input()] {
            fs::remove_dir_all(path).ignore_not_found()?;
        }

        capsid_host::sync_directory(directory)?;
        job.cleanup = CleanupState::ResourcesRemoved;
        self.save(job)
    }

    fn start(&mut self, job: &mut Preparation, shared: Reservations, room: Room) -> Result<()> {
        let builders = self.reservations()?;
        if builders.memory_mib >= u64::from(self.concurrency.0) * BUILDER_MEMORY_MIB
            || !admitted(
                &self.root,
                room,
                shared,
                builders,
                &Config::load(&self.root, job.id)?,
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
        self.root.preparation(job.id).write_launch_intent()?;
        let placement = if let Some(units) = &self.drivers.systemd {
            Placement::Unit {
                units,
                attempt: job.attempt,
                limits: UnitLimits {
                    memory_mib: BUILDER_MEMORY_MIB,
                    granted_mib: BUILDER_MEMORY_MIB,
                    vcpus: BUILDER_VCPUS,
                    tasks: BUILDER_TASKS,
                },
            }
        } else {
            Placement::Child
        };
        let invocation = Invocation::new(&self.root, Task::PrepareImage { id: job.id });
        self.children.extend(spawn_helper(
            &self.drivers.executable,
            &invocation,
            placement,
        )?);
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
    root: &StateRoot,
    jobs: &[(PreparationId, AttemptId)],
) -> Result<Vec<ContentDigest>> {
    let mut images = Vec::new();
    for (id, attempt) in jobs {
        let Some(snapshot) = Snapshot::load(root, *id, *attempt)? else {
            continue;
        };
        if let ExecutionState::Ready { image, .. } = snapshot.state {
            images.push(image.id);
        }
    }
    Ok(images)
}

fn admitted(
    root: &StateRoot,
    room: Room,
    shared: Reservations,
    builders: Reservations,
    config: &Config,
) -> Result<bool> {
    // Builders that just started have not taken their memory yet.
    let needed = builders
        + Reservations {
            memory_mib: BUILDER_MEMORY_MIB,
            ..Reservations::default()
        };
    Ok(room.shortage(shared + needed, needed).is_none()
        && (shared + builders).fits_disk(
            capsid_host::available_disk_bytes(root)?,
            disk_reservation(root, config)?,
        ))
}

fn disk_reservation(root: &StateRoot, config: &Config) -> Result<u64> {
    let archive = root.artifact(&config.request.archive).metadata()?.len();
    if config.request.runtime != Runtime::Firecracker {
        // The layout it unpacks to check the image, and the copy it publishes.
        return Ok(2 * archive);
    }
    Ok(archive
        + Disks::for_archive(archive).bytes()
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
fn formatter_unconfirmed(formatter: &ProcessState) -> Result<Option<&'static str>> {
    match formatter {
        ProcessState::Running { process } => Ok((!capsid_host::terminate_and_confirm(
            process,
            Duration::ZERO,
        )?)
        .then_some("builder formatter termination remains unconfirmed")),
        ProcessState::Starting => Ok(Some(
            "builder supervisor disappeared without an authoritative formatter spawn result",
        )),
        ProcessState::NotStarted | ProcessState::Exited { .. } => Ok(None),
    }
}
