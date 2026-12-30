use std::{collections::BTreeMap, num::NonZeroU64};

use capsid_core::testing::Result;
use capsid_model::{
    ClusterId, DesiredState, InstanceId, NodeId, ObservedState, RuntimeMode, StartupStage,
    checkpoint::{
        Artifact, Attached, Checkpoint, Compatibility, Manifest, Modified, Programs, SealedFiles,
        State,
    },
    execution::{Command, Observation, Receipt},
    time::{BootId, UnixMillis},
    volume,
    worker::{CleanupState, WorkerRecord},
};
use capsid_protocol::ContentDigest;

use crate::ControllerStore;

pub fn compatibility() -> Compatibility {
    Compatibility {
        architecture: "x86_64".into(),
        cpu_digest: ContentDigest::of(b"cpu"),
        programs: Programs::Firecracker {
            host_kernel: "6.1".into(),
            vmm: artifact(),
        },
    }
}

fn artifact() -> Artifact {
    Artifact {
        size_bytes: 1,
        digest: ContentDigest::of(b"piece"),
    }
}

// What a worker reports of a capture of the checkpoint's instance.
pub fn manifest(store: &ControllerStore, record: &Checkpoint) -> Result<Manifest> {
    let spec = store.find_instance(record.instance)?.spec;
    let mounts = spec.mounts.len();
    Ok(Manifest {
        mode: RuntimeMode::Confined,
        version: 1,
        id: record.id,
        project: record.project,
        instance: record.instance,
        source_attempt: record.source_attempt,
        spec,
        compatibility: compatibility(),
        attached: Attached::Firecracker {
            kernel: artifact(),
            runtime_disk: artifact(),
            application: artifact(),
        },
        sealed: Some(SealedFiles {
            memory: artifact(),
            used_memory_bytes: 0,
            state: vec![artifact()],
            private_disk: artifact(),
            volumes: vec![artifact(); if record.purpose.in_place() { 0 } else { mounts }],
        }),
        left_volumes: vec![
            Modified {
                seconds: 1,
                nanoseconds: 0,
            };
            if record.purpose.in_place() { mounts } else { 0 }
        ],
    })
}

// Plays workers that do at once what the controller asks of them, and the
// controller's polls of what they report.
#[derive(Default)]
pub struct Workers {
    heard: BTreeMap<NodeId, Receipt>,

    reports: BTreeMap<(NodeId, InstanceId), u64>,

    unreported: BTreeMap<NodeId, Vec<Command>>,

    unclean: BTreeMap<NodeId, Vec<Command>>,

    // What each worker was told last of each instance it has.
    pub told: BTreeMap<(NodeId, InstanceId), Command>,
}

impl Workers {
    // Lets `node` carry out everything it is asked for now.
    pub fn run(&mut self, store: &mut ControllerStore, node: NodeId) -> Result {
        while let Some(command) = self.accept(store, node)? {
            self.carry_out(store, node, command)?;
            settle_checkpoints(store)?;
        }

        for command in self.unreported.remove(&node).unwrap_or_default() {
            self.carry_out(store, node, command)?;
        }

        for command in self.unclean.remove(&node).unwrap_or_default() {
            self.fail(store, node, command, CleanupState::TerminationConfirmed)?;
        }
        settle_checkpoints(store)
    }

    fn accept(&mut self, store: &mut ControllerStore, node: NodeId) -> Result<Option<Command>> {
        let Some(command) = store.worker_command(node, self.heard.get(&node))? else {
            return Ok(None);
        };
        self.heard.insert(node, command.receipt()?);
        store.worker_command(node, self.heard.get(&node))?;
        for pending in [&mut self.unreported, &mut self.unclean] {
            if let Some(commands) = pending.get_mut(&node) {
                commands.retain(|old| old.instance.id != command.instance.id);
            }
        }
        Ok(Some(command))
    }

    // `node` carries out its next command, and reports that only with its next
    // `run`.
    pub fn run_unheard(&mut self, store: &mut ControllerStore, node: NodeId) -> Result {
        if let Some(command) = self.accept(store, node)? {
            self.told
                .insert((node, command.instance.id), command.clone());
            self.unreported.entry(node).or_default().push(command);
        }
        Ok(())
    }

    // `node` takes its next command, and reports that the instance failed if it
    // was to run. With a cleanup that is pending, it may run until the next
    // `run`.
    pub fn run_failing(
        &mut self,
        store: &mut ControllerStore,
        node: NodeId,
        cleanup: CleanupState,
    ) -> Result {
        match self.accept(store, node)? {
            Some(command) if command.instance.desired == DesiredState::Running => {
                self.fail(store, node, command, cleanup)
            }
            Some(command) => self.carry_out(store, node, command),
            None => Ok(()),
        }
    }

    fn fail(
        &mut self,
        store: &mut ControllerStore,
        node: NodeId,
        command: Command,
        cleanup: CleanupState,
    ) -> Result {
        let observed = ObservedState::Failed {
            stage: StartupStage::Application,
            category: None,
            reason: "the instance failed".into(),
        };
        self.report(store, node, &command, observed, cleanup)?;
        let key = (node, command.instance.id);
        if cleanup == CleanupState::Pending {
            self.told.insert(key, command.clone());
            self.unclean.entry(node).or_default().push(command);
        } else {
            self.told.remove(&key);
        }
        Ok(())
    }

    fn carry_out(&mut self, store: &mut ControllerStore, node: NodeId, command: Command) -> Result {
        let (observed, cleanup) = match command.instance.desired {
            DesiredState::Running => (
                ObservedState::Running {
                    application_ready: true,
                    readiness: None,
                    sidecars: Vec::new(),
                    changes: 0,
                },
                CleanupState::Pending,
            ),
            DesiredState::Stopped => (
                ObservedState::Stopped { outcome: None },
                CleanupState::TerminationConfirmed,
            ),
            DesiredState::Absent => (ObservedState::Removed, CleanupState::ResourcesRemoved),
        };
        self.report(store, node, &command, observed, cleanup)?;
        self.told.insert((node, command.instance.id), command);
        Ok(())
    }

    // Reports `observed` of the instance and the work on its checkpoints as
    // done.
    pub fn report(
        &mut self,
        store: &mut ControllerStore,
        node: NodeId,
        command: &Command,
        observed: ObservedState,
        cleanup: CleanupState,
    ) -> Result {
        let mut instance = command.instance.clone();
        instance.observed = observed.clone();
        let mut checkpoints = command.checkpoints.clone();
        for record in &mut checkpoints {
            match record.state {
                State::Creating => {
                    record.manifest = Some(manifest(store, record)?);
                    record.state = State::Captured;
                }
                State::Deleting => record.state = State::Deleted,
                _ => {}
            }
        }

        let sequence = self.reports.entry((node, instance.id)).or_default();
        *sequence += 1;
        let ownership = WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: BootId::new(),
            supervisor: None,
            observed,
            cleanup,
        };
        store.worker_observation(
            node,
            &Observation {
                checkpoints,
                lease: None,
                management: Vec::new(),
                collected: Vec::new(),
                sequence: NonZeroU64::new(*sequence).ok_or("zero")?,
                command_sequence: command.sequence,
                instance,
                ownership: Some(ownership),
                held: None,
                completion: None,
            },
            UnixMillis::from_ms(1),
        )?;
        Ok(())
    }

    // The same for the volumes on `node`.
    pub fn run_volumes(store: &mut ControllerStore, node: NodeId) -> Result {
        for volume in store.volume_snapshot(ClusterId::new(), node)?.volumes {
            if volume
                .moving
                .is_some_and(|moving| moving.export == volume::Export::Requested)
            {
                store.finish_volume_export(volume.id, UnixMillis::now())?;
            }

            match volume.state {
                volume::State::Creating => {
                    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
                }
                volume::State::Deleting => {
                    store.observe_volume(volume.id, volume::State::Removed, UnixMillis::now())?;
                }
                _ => {}
            }
        }

        store.advance_volume_moves(UnixMillis::now())?;
        Ok(())
    }

    // The same for the copies of checkpoints that `node` makes.
    pub fn run_copies(store: &mut ControllerStore, node: NodeId) -> Result {
        for route in store.checkpoint_routes(node)? {
            if route.copy.is_some_and(|copy| copy.node == node) {
                store.finish_checkpoint_copy(route.checkpoint, node)?;
            }
        }
        Ok(())
    }
}

// What the controller's poll makes of a checkpoint once its instance stopped or
// runs again.
fn settle_checkpoints(store: &mut ControllerStore) -> Result {
    for mut record in store.list_settling_checkpoints()? {
        let instance = store.find_instance(record.instance)?;
        let ended = store.restart_ready(&instance)?;
        let failed = match &instance.observed {
            ObservedState::Failed { reason, .. } if ended => Some(reason.clone()),
            _ => None,
        };
        let settled = match record.state {
            State::Captured => record.keep_running || ended,
            State::Restoring { .. } => {
                matches!(instance.observed, ObservedState::Running { .. }) || failed.is_some()
            }
            _ => false,
        };
        if settled {
            record.state = State::Ready;
            record.last_error = failed;
            store.observe_checkpoint(&record, UnixMillis::from_ms(1))?;
        }
    }
    Ok(())
}
