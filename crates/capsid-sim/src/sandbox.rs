// The sandboxes of a simulated worker. Each is a socket that answers the
// guest API, and perhaps a program that calls it.

use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use axum::Router;
use capsid_attempt::private_network::Context;
use capsid_core::{ErrorReport as _, IgnoreNotFound as _, diagnostic};
use capsid_error::Result;
use capsid_guest_gateway::gateway::{self, Gateway};
use capsid_host::ProcessOnBoot;
use capsid_model::{
    AttemptId, Instance,
    fault::InstanceAction,
    private_network::Network,
    workload::{Handover, HandoverStage, REPLICA_ENVIRONMENT},
};
use capsid_protocol::{ExitOutcome, guest::LifecycleEventKind};
use capsid_workspace_host::Attempt;
use rustix::process::{Signal, getuid};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{Notify, watch},
};
use tokio_util::sync::CancellationToken;

use crate::{
    lifecycle::Lifecycle,
    process::{Process, Shared, State, Told},
    program::Launch,
};

// How much of an attempt's ID its socket's name has, which keeps the path short
// enough for a socket.
const ID_DIGITS: usize = 8;

// The replica's own socket, beside `NAME.sock`, which leads to its newest attempt.
pub(crate) fn socket(directory: &Path, name: &str, attempt: AttemptId) -> PathBuf {
    let id = attempt.to_string();
    let id = &id[id.len() - ID_DIGITS..];
    directory.join(format!("{name}.{id}.sock"))
}

struct Sandbox {
    socket: PathBuf,

    // The replica's name, which leads to its newest attempt.
    link: PathBuf,

    lifecycle: Arc<Lifecycle>,

    paused: watch::Sender<bool>,

    stop: CancellationToken,

    process: Option<Process>,
}

// What the programs of a worker need.
pub(crate) struct Programs {
    pub(crate) shared: Shared,

    // The worker's networks, once it knows them.
    pub(crate) networks: Vec<Network>,

    // Where the worker takes calls to their services.
    pub(crate) calls: PathBuf,

    // The directory with one for each volume, named by its ID.
    pub(crate) volumes: PathBuf,

    // Hears when a program is ready or has ended.
    pub(crate) changed: Arc<Notify>,
}

pub(crate) struct Sandboxes {
    directory: PathBuf,

    gateway: Arc<Gateway>,

    // None if the sandboxes are only sockets.
    pub(crate) programs: Option<Programs>,

    running: BTreeMap<AttemptId, Sandbox>,
}

#[derive(Clone, Copy)]
pub(crate) enum Ending {
    Stop,

    Kill,
}

impl Sandboxes {
    pub(crate) fn new(
        directory: PathBuf,
        gateway: Arc<Gateway>,
        programs: Option<Programs>,
    ) -> Self {
        Self {
            directory,
            gateway,
            programs,
            running: BTreeMap::new(),
        }
    }

    // Starts the sandbox, or tells one that runs what changed.
    pub(crate) fn run(&mut self, instance: &Instance) -> Result<State> {
        if !self.running.contains_key(&instance.attempt) {
            let Some(sandbox) = self.start(instance)? else {
                return Ok(State::Starting);
            };
            self.running.insert(instance.attempt, sandbox);
        }

        let Some(sandbox) = self.running.get(&instance.attempt) else {
            return Ok(State::Starting);
        };
        if let Some(Handover {
            reason,
            stage: HandoverStage::Told,
            deadline_at,
        }) = &instance.handover
        {
            sandbox.lifecycle.record(LifecycleEventKind::Stopping {
                reason: reason.to_string(),
                deadline_at: *deadline_at,
            });
        }

        let paused = instance
            .fault
            .as_ref()
            .is_some_and(|fault| fault.action == InstanceAction::Pause);
        let before = sandbox.paused.send_replace(paused);
        let Some(process) = &sandbox.process else {
            return Ok(State::Ready);
        };
        if paused != before {
            process.tell(Told::Pause(paused));
        }
        Ok(process.state())
    }

    // Starts nothing while the worker doesn't know the sandbox's network yet.
    fn start(&self, instance: &Instance) -> Result<Option<Sandbox>> {
        let network = self
            .programs
            .as_ref()
            .zip(instance.spec.private_network.as_ref())
            .map(|(programs, attachment)| {
                programs
                    .networks
                    .iter()
                    .find(|network| network.id == attachment.network)
                    .map(|network| Context {
                        instance: instance.id,
                        attempt: instance.attempt,
                        attachment: attachment.clone(),
                        network: network.clone(),
                        socket: programs.calls.clone(),
                    })
            });
        let network = match network {
            Some(None) => return Ok(None),
            Some(network) => network,
            None => None,
        };
        let name = instance
            .spec
            .environment
            .get(REPLICA_ENVIRONMENT)
            .map_or_else(|| instance.spec.name.to_string(), Clone::clone);
        let socket = socket(&self.directory, &name, instance.attempt);
        let link = self.directory.join(format!("{name}.sock"));
        let listener = UnixListener::bind(&socket)?;
        let attempt = Arc::new(Attempt {
            instance: instance.clone(),
            process: ProcessOnBoot::current()?.process,
            uid: getuid().as_raw(),
        });
        let sandbox = Sandbox {
            socket,
            link,
            lifecycle: Arc::default(),
            paused: watch::Sender::new(false),
            stop: CancellationToken::new(),
            process: None,
        };
        let serving = Serving {
            gateway: Arc::clone(&self.gateway),
            attempt,
            lifecycle: Arc::clone(&sandbox.lifecycle),
            paused: sandbox.paused.subscribe(),
        };
        tokio::spawn(
            sandbox
                .stop
                .clone()
                .run_until_cancelled_owned(serving.accept(listener, sandbox.stop.clone())),
        );
        let staged = sandbox.socket.with_extension("link");
        symlink(&sandbox.socket, &staged)?;
        fs::rename(&staged, &sandbox.link)?;
        let process = self
            .programs
            .as_ref()
            .map(|programs| launch(programs, instance, &name, &sandbox.socket, network))
            .transpose()?;
        Ok(Some(Sandbox { process, ..sandbox }))
    }

    // Ends the sandbox, and answers whether it has ended.
    pub(crate) fn end(&self, instance: &Instance, ending: Ending) -> State {
        let sandbox = self.running.get(&instance.attempt);
        match (sandbox.and_then(|sandbox| sandbox.process.as_ref()), ending) {
            (None, Ending::Stop) => State::Ended(None),
            (None, Ending::Kill) => State::Ended(Some(ExitOutcome::Signal(Signal::KILL.as_raw()))),
            (Some(process), ending) => {
                process.tell(match ending {
                    Ending::Stop => {
                        Told::Stop(Duration::from_millis(instance.spec.process.stop_grace_ms))
                    }
                    Ending::Kill => Told::Kill,
                });
                process.state()
            }
        }
    }

    // Forgets a sandbox that has ended.
    pub(crate) fn remove(&mut self, attempt: AttemptId) -> io::Result<()> {
        let Some(sandbox) = self.running.remove(&attempt) else {
            return Ok(());
        };
        if let Some(programs) = &self.programs {
            programs.shared.ports.remove(attempt);
            fs::remove_file(ports(&sandbox.socket)).ignore_not_found()?;
        }

        sandbox.stop.cancel();
        fs::remove_file(&sandbox.socket).ignore_not_found()?;
        let leads_here = fs::read_link(&sandbox.link)
            .ignore_not_found()?
            .is_some_and(|target| target == sandbox.socket);
        if leads_here {
            fs::remove_file(&sandbox.link)?;
        }
        Ok(())
    }
}

// Where others reach the ports of the program whose guest API is at `socket`.
pub(crate) fn ports(socket: &Path) -> PathBuf {
    socket.with_extension("ports")
}

fn launch(
    programs: &Programs,
    instance: &Instance,
    name: &str,
    socket: &Path,
    network: Option<Context>,
) -> Result<Process> {
    let provided = instance
        .spec
        .private_network
        .as_ref()
        .and_then(|attachment| attachment.provide.first())
        .map(|service| service.port);
    let launch = Launch {
        attempt: instance.attempt,
        argv: instance.spec.argv.clone(),
        environment: instance.spec.environment.clone(),
        stop_signal: instance.spec.process.stop_signal.number(),
        guest_api: socket.to_owned(),
        ports: ports(socket),
        network,
        volumes: instance
            .spec
            .mounts
            .iter()
            .map(|mount| {
                let volume = programs.volumes.join(mount.volume.to_string());
                (PathBuf::from(&mount.target), volume)
            })
            .collect(),
    };
    programs
        .shared
        .ports
        .add(instance.attempt, name.to_owned(), launch.ports.clone());
    Process::start(
        name,
        &socket.with_extension("json"),
        &launch,
        provided,
        &programs.shared,
        Arc::clone(&programs.changed),
    )
}

// What the connections of one sandbox are served with.
#[derive(Clone)]
struct Serving {
    gateway: Arc<Gateway>,

    attempt: Arc<Attempt>,

    lifecycle: Arc<Lifecycle>,

    paused: watch::Receiver<bool>,
}

impl Serving {
    async fn accept(self, listener: UnixListener, stop: CancellationToken) {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let serving = self.clone().serve(stream);
                    tokio::spawn(stop.clone().run_until_cancelled_owned(serving));
                }
                Err(error) => {
                    diagnostic::error!("a sandbox's guest API: {}", error.report());
                    return;
                }
            }
        }
    }

    // A paused sandbox sends nothing, so its requests wait here.
    async fn serve(mut self, stream: UnixStream) {
        if self.paused.wait_for(|paused| !paused).await.is_err() {
            return;
        }

        let router: Router = self
            .lifecycle
            .router()
            .fallback_service(self.gateway.router(self.attempt));
        // A program may leave before its answer.
        let _ = gateway::serve(router, stream).await;
    }
}
