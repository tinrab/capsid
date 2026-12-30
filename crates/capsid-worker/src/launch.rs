use std::{
    collections::BTreeMap,
    fs,
    time::{Duration, Instant},
};

use capsid_attempt::{SupervisorConfig, private_network};
use capsid_bundle as bundle;
use capsid_core::{IgnoreNotFound, files};
use capsid_dataset as dataset;
use capsid_disk::{Disk, DiskLease};
use capsid_egress::{gateway, lease::Owner};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{StateRoot, secret::LaunchEnvironment, systemd::UnitLimits};
use capsid_model::{
    AttemptId, EgressPolicy, Instance, InstanceSpec, Runtime, RuntimeMode, Validate, VolumeId,
    private_network::Network,
};
use capsid_network as network;
use capsid_protocol::{GuestAction, GuestRequest, encode_frame};
use capsid_runtime::{
    Channel, Purpose,
    gpu::{self, Assignment},
};
use capsid_task::{AttemptTask, Invocation, Placement, spawn_helper};
use capsid_volume as volume;

use crate::{Worker, admission::reserved_memory};

const LAUNCH_RETRY_INTERVAL: Duration = Duration::from_secs(1);

const SUPERVISOR_TASKS: u64 = 64;

// gVisor backs the sandbox's threads with threads on the host.
const GVISOR_TASKS: u64 = 8192;

// Checks a spec against its bundles and the limits of a launch, which any host
// that holds the bundles can do.
pub fn validate_launch(root: &StateRoot, spec: &InstanceSpec) -> Result<()> {
    spec.validate()?;
    bundle::check(root, &spec.bundles)?;
    check_frame_size(spec)
}

// A guest takes its launch in one frame, so what a spec tells the guest is
// limited to the size of one. The IDs only take the room that real ones will.
fn check_frame_size(spec: &InstanceSpec) -> Result<()> {
    let request = GuestRequest {
        version: capsid_protocol::VERSION,
        attempt_id: AttemptId::new(),
        request_id: "main-launch".to_owned(),
        action: GuestAction::Launch {
            workspaces: Vec::new(),
            argv: spec.argv.clone(),
            env: spec.environment.clone(),
            settings: Box::new(spec.process.clone()),
            identity: spec.identity.clone(),
            secrets: spec.secrets.clone(),
        },
    };
    encode_frame(&request)?;
    Ok(())
}

impl Worker {
    fn validate_egress(&self, policy: EgressPolicy, runtime: Runtime) -> Result<()> {
        if policy.is_governed() {
            self.egress()?;
        }

        // The host runtime shares the host's network and makes none.
        if policy != EgressPolicy::None && runtime != Runtime::Host {
            network::preflight(self.mode)?;
        }
        Ok(())
    }

    // `filled` are the volumes a fork's restore fills from its checkpoint, which
    // have no data until then.
    pub fn validate(&self, spec: &InstanceSpec, filled: &[VolumeId]) -> Result<()> {
        validate_launch(&self.root, spec)?;
        self.drivers.runtime(spec.runtime)?;
        if spec.runtime == Runtime::Gvisor
            && !spec.mounts.is_empty()
            && self.mode == RuntimeMode::Confined
        {
            return Err(Error::unsupported(
                "a confined worker cannot mount volumes for gvisor instances, which takes root",
            ));
        }

        for mount in &spec.mounts {
            if spec.runtime == Runtime::Docker {
                if !self.drivers.engine()?.volume_exists(mount.volume)? {
                    return Err(Error::internal(
                        "volume is missing or is not a docker volume",
                    ));
                }

                continue;
            }

            if filled.contains(&mount.volume) {
                continue;
            }

            let backing = self.root.volume(mount.volume).data();
            volume::check_backend(&backing)?;
            if !fs::symlink_metadata(backing)?.is_file() {
                return Err(Error::internal(
                    "volume backing is missing or not a regular file",
                ));
            }
        }

        if spec.private_network.is_some() {
            network::preflight_private(self.mode)?;
        }
        self.validate_egress(spec.egress, spec.runtime)
    }

    pub(crate) fn prepare_and_launch(
        &mut self,
        instance: &Instance,
        gpus: Option<Assignment>,
    ) -> Result<()> {
        if let Some(gpus) = &gpus {
            let mut validation = LaunchEnvironment::new(&instance.spec.environment);
            validation.configure_gpus(&gpus.uuids(), gpu::library_path(instance.spec.runtime));
            validation.validate_launch(
                &instance.spec.argv,
                &instance.spec.process,
                &instance.startup_workspaces,
            )?;
        }

        // The cache evicts the images that were unused for the longest first. A
        // restarted instance may not need the record of its image any more.
        let image = &instance.spec.image;
        self.images.cache().mark_used(image).ignore_not_found()?;
        // A VM mounts a version as a disk, a container as a directory.
        for key in instance.spec.datasets.iter().filter_map(dataset::Key::of) {
            if instance.spec.runtime == Runtime::Firecracker {
                dataset::disk(&self.root, &key)?;
            } else {
                dataset::check_out(&self.root, &key)?;
            }
        }

        // An instance may come back to a worker that removed it.
        if instance.previous_attempt.is_none() {
            DiskLease::renew(&self.root, Disk::Instance(instance.id))?;
        }

        let directory = self.root.attempt(instance.attempt);
        files::private_directory(&directory)?;
        let private_context = self.private_context(instance)?;
        let restore = self
            .journal
            .checkpoint_restore_source(instance.id, instance.attempt)?;
        let config = SupervisorConfig {
            vm_files: match instance.spec.runtime {
                Runtime::Firecracker => {
                    let checkpoint = restore.as_ref().map(|source| source.checkpoint);
                    Some(self.images.vm_files(image, checkpoint)?)
                }
                Runtime::Gvisor | Runtime::Docker | Runtime::Host => None,
            },
            egress: self.egress_context(instance)?,
            restore,
            startup_workspaces: instance.startup_workspaces.clone(),
            private_context,
            publisher: instance.publisher,
            growing: self.growing_volumes(instance)?,
            require_existing_disk: self.root.stored_instance(instance.id).try_exists()?,
            purpose: Purpose::Application,
            network: self.network.clone(),
            network_mib: instance.network_mib,
            project: instance.project,
            instance: instance.id,
            attempt: instance.attempt,
            spec: instance.spec.clone(),
            changes: instance.changes,
            lifetime_ends_at: instance.lifetime_ends_at,
            mode: self.mode,
            runtime: self.drivers.runtime(instance.spec.runtime)?,
            gpus,
        };
        Channel::of(&self.root, &config.launch()).check()?;
        capsid_host::atomic_json(&directory.supervisor(), &config)?;
        directory.write_launch_intent()?;
        fault::point(&self.root, "worker_launch_intent", instance.attempt)?;
        self.launch_supervisor(instance.attempt, &instance.spec)
    }

    // Those that the instance writes to and whose files are smaller than their size.
    fn growing_volumes(&self, instance: &Instance) -> Result<BTreeMap<VolumeId, u64>> {
        if instance.spec.mounts.is_empty() {
            return Ok(BTreeMap::new());
        }

        let volumes = self.journal.list_worker_volumes()?;
        Ok(volumes
            .into_iter()
            .filter(|volume| {
                volume.growing.is_some()
                    && instance
                        .spec
                        .mounts
                        .iter()
                        .any(|mount| mount.volume == volume.id && !mount.read_only)
            })
            .map(|volume| (volume.id, volume.spec.size_mib))
            .collect())
    }

    fn egress_context(&self, instance: &Instance) -> Result<Option<gateway::Context>> {
        if !instance.spec.egress.is_governed() {
            return Ok(None);
        }

        Ok(Some(gateway::Context {
            api_socket: self.egress()?.socket(),
            owner: Owner {
                instance: instance.id,
                attempt: instance.attempt,
            },
        }))
    }

    // Writes the changes of an instance that its attempt runs without into the
    // configuration, where its supervisor finds them.
    pub(crate) fn hand_over_changes(&self, instance: &Instance) -> Result<()> {
        if instance.runs_as_changed() {
            return Ok(());
        }

        let mut config = SupervisorConfig::load(&self.root, instance.attempt)?;
        if config.changes == instance.changes {
            return Ok(());
        }

        config.spec.clone_from(&instance.spec);
        config.lifetime_ends_at = instance.lifetime_ends_at;
        config.egress = self.egress_context(instance)?;
        config.changes = instance.changes;
        let directory = self.root.attempt(instance.attempt);
        Ok(capsid_host::atomic_json(&directory.supervisor(), &config)?)
    }

    fn private_context(&self, instance: &Instance) -> Result<Option<private_network::Context>> {
        let Some(attachment) = &instance.spec.private_network else {
            return Ok(None);
        };
        let networks: Vec<Network> = capsid_host::read_json(&self.root.private_networks())?;
        let network = networks
            .into_iter()
            .find(|network| network.id == attachment.network)
            .ok_or_else(|| Error::internal("private network catalogue is unavailable"))?;
        network.validate_attachment(attachment)?;
        Ok(Some(private_network::Context {
            instance: instance.id,
            attempt: instance.attempt,
            attachment: attachment.clone(),
            network,
            socket: self
                .private_socket
                .clone()
                .ok_or_else(|| Error::unsupported("this worker has no private network gateway"))?,
        }))
    }

    // Does nothing for a moment after the last launch of the attempt. The
    // supervisor's lock and durable status claim permit retrying only
    // bootstrap: a claimed attempt is never launched a second time.
    pub(crate) fn launch_supervisor(
        &mut self,
        attempt: AttemptId,
        spec: &InstanceSpec,
    ) -> Result<()> {
        self.supervisor_launches
            .retain(|_, last| last.elapsed() < LAUNCH_RETRY_INTERVAL);
        if self.supervisor_launches.contains_key(&attempt) {
            return Ok(());
        }

        self.supervisor_launches.insert(attempt, Instant::now());
        let placement = if let Some(units) = &self.drivers.systemd {
            let reserved = reserved_memory(spec)?;
            let memory_mib = reserved.memory_mib.saturating_add(reserved.burst_mib);
            let granted_mib = if self.budget.overcommits() {
                self.budget
                    .granted_mib(attempt)
                    .unwrap_or(reserved.memory_mib)
            } else {
                memory_mib
            };
            Placement::Unit {
                units,
                attempt,
                limits: UnitLimits {
                    memory_mib,
                    granted_mib,
                    vcpus: u64::from(spec.resources.vcpus),
                    tasks: match spec.runtime {
                        Runtime::Gvisor => GVISOR_TASKS,
                        Runtime::Firecracker | Runtime::Docker | Runtime::Host => SUPERVISOR_TASKS,
                    },
                    stop_grace_ms: spec.process.stop_grace_ms,
                },
            }
        } else {
            Placement::Child
        };
        let invocation = Invocation::of_attempt(&self.root, AttemptTask::Supervise, attempt);
        self.children.extend(spawn_helper(
            &self.drivers.executable,
            &invocation,
            placement,
        )?);
        Ok(())
    }
}
