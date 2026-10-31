//! Launch validation, preparation, and supervisor creation.

use super::Worker;
use crate::{
    domain::{
        self, AttemptId, DesiredState, Instance, InstanceId, InstanceSpec, Isolation, Runtime,
    },
    egress::{
        self, EgressPolicy,
        gateway::{self, Proxied},
    },
    fault, host, image, ports,
    private_network::{GatewayKind, Network},
    runtime::{Channel, docker},
    secrets::{self, LaunchEnvironment},
    supervisor::{self, RuntimeMode, SupervisorConfig},
    volume_jobs,
    worker::IntentStore,
};
use std::{
    fs::{self, File},
    io::{self, Write},
    net::Shutdown,
    os::{fd::OwnedFd, unix::net::UnixStream},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

impl Worker {
    /// Validate a resolved specification at the API boundary before durable creation.
    pub(crate) fn validate_egress(&self, policy: EgressPolicy) -> io::Result<()> {
        if policy.policy().is_some()
            && !self.egress_authority
            && (self.private_api.is_none()
                || self.private_gateway_kind != GatewayKind::ControllerApi)
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "restricted egress requires an authenticated network authority adapter",
            ));
        }
        if policy != EgressPolicy::None {
            egress::preflight()?;
        }
        Ok(())
    }

    /// Validate a resolved specification at the API boundary before durable creation.
    pub fn validate(&self, spec: &InstanceSpec) -> io::Result<()> {
        self.validate_image(spec)?;
        if spec.isolation == Isolation::Gvisor && !self.paths.gvisor() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "this worker has no working gvisor runtime",
            ));
        }
        if usize::from(spec.resources.gpus) > self.paths.gpus().len() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "this worker has {} GPUs for docker instances",
                    self.paths.gpus().len()
                ),
            ));
        }
        if spec.isolation == Isolation::Gvisor
            && spec.resources.gpus > 0
            && self
                .paths
                .docker
                .as_ref()
                .is_none_or(|docker| docker.gvisor_gpu.is_none())
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "this worker has no working gvisor GPU runtime",
            ));
        }
        if spec.runtime == Runtime::Docker && spec.isolation < self.paths.minimum_isolation() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "this worker runs docker instances only with {} isolation",
                    self.paths.minimum_isolation()
                ),
            ));
        }
        for mount in &spec.mounts {
            if spec.runtime == Runtime::Docker {
                if !docker::volume_exists(&self.paths.docker()?.socket, mount.volume)? {
                    return Err(io::Error::other(
                        "volume is missing or is not a docker volume",
                    ));
                }
                continue;
            }
            let backing = volume_jobs::directory(&self.root, mount.volume).join("data.ext4");
            volume_jobs::check_backend(&backing)?;
            if !fs::symlink_metadata(backing)?.is_file() {
                return Err(io::Error::other(
                    "volume backing is missing or not a regular file",
                ));
            }
        }
        if spec.private_network.is_some() {
            egress::preflight_private()?;
        }
        self.validate_egress(spec.egress)
    }

    /// Validate image and process input without assuming execution is on this host.
    pub(crate) fn validate_image(&self, spec: &InstanceSpec) -> io::Result<()> {
        spec.runtime.validate(spec)?;
        secrets::validate_bindings(&spec.secret_environment, &spec.env)?;
        if !spec.secret_environment.is_empty() && self.mode != RuntimeMode::DiagnosticUnjailed {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "managed secret environments currently require the diagnostic direct supervisor",
            ));
        }
        crate::restart::validate(spec.restart, spec.auto_remove)?;
        spec.validate_storage()?;
        domain::validate_launch_input(&spec.name, &spec.resources, &spec.argv, &spec.env)?;
        ports::validate(&spec.published_ports)?;
        spec.tcp_ports()?;
        if let Some(attachment) = &spec.private_network {
            attachment.validate()?;
        }
        if !image::valid_content_id(&spec.image) {
            return Err(io::Error::other("invalid imported image identity"));
        }
        spec.process.validate()?;
        image::check_prepared(&self.root, &spec.image, spec.runtime)?;
        let request = cell_protocol::GuestRequest {
            version: cell_protocol::VERSION,
            attempt_id: "00000000-0000-0000-0000-000000000000".to_owned(),
            request_id: "main-launch".to_owned(),
            action: cell_protocol::GuestAction::Launch {
                workspaces: Vec::new(),
                argv: spec.argv.clone(),
                env: spec.env.clone(),
                settings: spec.process.clone(),
            },
        };
        let mut frame = Vec::new();
        cell_protocol::write_frame(&mut frame, &request)?;
        if spec.argv.is_empty() || spec.argv[0].is_empty() {
            return Err(io::Error::other(
                "invalid application arguments or environment",
            ));
        }
        Ok(())
    }

    pub(super) fn prepare_and_launch(
        &mut self,
        instance: &Instance,
        store: &mut impl IntentStore,
    ) -> io::Result<()> {
        // Resolve before the durable external-spawn authorization. A missing
        // key or value cannot make a never-launched attempt look uncertain.
        let environment = self.launch_environment(instance, store)?;
        let mut validation = LaunchEnvironment::new(
            environment
                .as_ref()
                .map_or(&instance.spec.env, |environment| environment.expose()),
        );
        let address = gateway::proxy_address(instance.spec.runtime);
        match gateway::proxied(instance.spec.runtime, instance.spec.egress) {
            Proxied::Everything => {
                validation.configure_proxy(address, instance.spec.private_network.as_ref());
            }
            Proxied::Brokers => validation.configure_broker(address),
            Proxied::Nothing => {}
        }
        validation.validate_launch(
            &instance.spec.argv,
            &instance.spec.process,
            &instance.startup_workspaces,
        )?;
        drop(validation);
        let directory = self
            .root
            .join("attempts")
            .join(instance.attempt.to_string());
        supervisor::private_directory(&directory)?;
        let private_context = instance
            .spec
            .private_network
            .as_ref()
            .map(|attachment| -> io::Result<_> {
                let network = if self.private_gateway_kind == GatewayKind::WorkerRelay {
                    let networks: Vec<Network> =
                        host::read_json(&self.root.join("private-networks.json"))?;
                    networks.into_iter().find(|n| n.id == attachment.network)
                } else {
                    self.private_catalog.get(&attachment.network).cloned()
                }
                .ok_or_else(|| io::Error::other("private network catalogue is unavailable"))?;
                network.validate_attachment(attachment)?;
                Ok(crate::private_network::Context {
                    instance: instance.id,
                    attempt: instance.attempt,
                    attachment: attachment.clone(),
                    network,
                    gateway_kind: self.private_gateway_kind,
                    api_socket: self.private_api.clone().ok_or_else(|| {
                        io::Error::other("private gateway control endpoint is unavailable")
                    })?,
                })
            })
            .transpose()?;
        let config = SupervisorConfig {
            restricted_context: if instance.spec.egress.policy().is_some() {
                Some(gateway::Context {
                    api_socket: store
                        .restricted_authority()
                        .or_else(|| self.private_api.clone())
                        .ok_or_else(|| {
                            io::Error::other("restricted gateway authority endpoint is unavailable")
                        })?,
                    handle: store.launch_egress_grant(
                        instance,
                        self.journal.node_id().map_err(io::Error::other)?,
                    )?,
                })
            } else {
                None
            },
            template: store.template_source(instance.id)?,
            restore: store.checkpoint_restore_source(instance.id, instance.attempt)?,
            startup_workspaces: instance.startup_workspaces.clone(),
            private_context,
            publisher: instance.publisher,
            require_existing_disk: instance.previous_attempt.is_some(),
            purpose: supervisor::Purpose::Application,
            network: self.network.clone(),
            instance: instance.id,
            attempt: instance.attempt,
            spec: instance.spec.clone(),
            mode: self.mode,
            runtime: self.paths.runtime(instance.spec.runtime)?,
        };
        Channel::of(&self.root, &config).check()?;
        host::atomic_json(&directory.join("supervisor.json"), &config)?;
        let mut intent = File::options()
            .write(true)
            .create_new(true)
            .open(directory.join("launch.intent"))?;
        intent
            .write_all(b"Supervisor must durably claim this attempt before creating its VMM.\n")?;
        intent.sync_all()?;
        File::open(&directory)?.sync_all()?;
        fault::checkpoint(&self.root, "worker_launch_intent", instance.attempt)?;
        self.spawn_supervisor(instance, environment.as_ref())
    }

    pub(super) fn retry_bootstrap(
        &mut self,
        instance: &Instance,
        store: &impl IntentStore,
    ) -> io::Result<()> {
        // The supervisor's lock and durable status claim permit retrying only
        // bootstrap. A claimed attempt is never launched a second time.
        let now = Instant::now();
        if self
            .bootstrap_retries
            .get(&instance.attempt)
            .is_none_or(|last| now.duration_since(*last) >= Duration::from_secs(1))
        {
            self.bootstrap_retries.insert(instance.attempt, now);
            let environment = match if instance.desired == DesiredState::Stopped {
                // stop.json is checked before the supervisor reads launch input.
                // Cleanup must work after the controller has stopped authorizing values.
                Ok(None)
            } else {
                self.launch_environment(instance, store)
            } {
                Ok(environment) => environment,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) => return Err(error),
            };
            self.spawn_supervisor(instance, environment.as_ref())?;
        }
        Ok(())
    }

    pub(super) fn spawn_supervisor(
        &mut self,
        instance: &Instance,
        environment: Option<&LaunchEnvironment>,
    ) -> io::Result<()> {
        self.bootstrap_retries
            .insert(instance.attempt, Instant::now());
        self.launch_supervisor_input(
            instance.attempt,
            &instance.spec,
            environment.map(|env| (instance.id, env)),
        )
    }

    pub(crate) fn launch_supervisor(
        &mut self,
        attempt: AttemptId,
        spec: &InstanceSpec,
    ) -> io::Result<()> {
        self.launch_supervisor_input(attempt, spec, None)
    }

    pub(super) fn launch_supervisor_input(
        &mut self,
        attempt: AttemptId,
        spec: &InstanceSpec,
        environment: Option<(InstanceId, &LaunchEnvironment)>,
    ) -> io::Result<()> {
        let mut handoff = None;
        let mut command;
        if self.mode == RuntimeMode::Jailed {
            command = Command::new("systemd-run");
            command
                .args([
                    "--quiet",
                    "--collect",
                    "--service-type=exec",
                    "--property=Restart=no",
                    "--property=KillMode=control-group",
                    "--property=TasksMax=64",
                ])
                .arg(format!("--unit={}", attempt.unit_name()))
                .arg(format!(
                    "--property=MemoryMax={}M",
                    spec.reserved_memory_mib()?
                ))
                .arg(format!(
                    "--property=CPUQuota={}%",
                    u32::from(spec.resources.vcpus) * 100
                ))
                .args(supervisor::unit_environment())
                .arg(&self.paths.cell);
        } else {
            command = Command::new(&self.paths.cell);
        }
        command
            .args(["internal", "supervise"])
            .arg("--state-dir")
            .arg(&self.root)
            .arg("--attempt")
            .arg(attempt.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if environment.is_some() {
            if self.mode != RuntimeMode::DiagnosticUnjailed {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "managed secret handoff requires a direct supervisor",
                ));
            }
            let (sender, receiver) = UnixStream::pair()?;
            sender.set_write_timeout(Some(Duration::from_secs(2)))?;
            command.stdin(Stdio::from(OwnedFd::from(receiver)));
            handoff = Some(sender);
        }
        if self.mode == RuntimeMode::Jailed {
            if !command.status()?.success() {
                return Err(io::Error::other("systemd supervisor launch failed"));
            }
        } else {
            self.children.push(command.spawn()?);
        }
        if let (Some(mut handoff), Some((instance, environment))) = (handoff, environment) {
            secrets::send_launch_environment(&mut handoff, instance, attempt, environment)?;
            handoff.shutdown(Shutdown::Write)?;
        }
        Ok(())
    }
}
