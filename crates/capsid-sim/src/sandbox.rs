// The sandboxes of a simulated worker. Each is a socket that answers the
// guest API, for a program that the simulator doesn't start.

use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    sync::Arc,
};

use axum::Router;
use capsid_core::{ErrorReport as _, IgnoreNotFound as _, diagnostic};
use capsid_error::Result;
use capsid_guest_gateway::gateway::{self, Gateway};
use capsid_host::ProcessOnBoot;
use capsid_model::{
    AttemptId, Instance,
    fault::InstanceAction,
    workload::{Handover, REPLICA_ENVIRONMENT},
};
use capsid_protocol::guest::LifecycleEventKind;
use capsid_workspace_host::Attempt;
use rustix::process::getuid;
use tokio::{
    net::{UnixListener, UnixStream},
    sync::watch,
};
use tokio_util::sync::CancellationToken;

use crate::lifecycle::Lifecycle;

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
}

pub(crate) struct Sandboxes {
    directory: PathBuf,

    gateway: Arc<Gateway>,

    running: BTreeMap<AttemptId, Sandbox>,
}

impl Sandboxes {
    pub(crate) fn new(directory: PathBuf, gateway: Arc<Gateway>) -> Self {
        Self {
            directory,
            gateway,
            running: BTreeMap::new(),
        }
    }

    // Starts the sandbox, or tells one that runs what changed.
    pub(crate) fn run(&mut self, instance: &Instance) -> Result<()> {
        if !self.running.contains_key(&instance.attempt) {
            let sandbox = self.start(instance)?;
            self.running.insert(instance.attempt, sandbox);
        }

        let Some(sandbox) = self.running.get(&instance.attempt) else {
            return Ok(());
        };
        if let Some(Handover {
            reason,
            deadline_at,
            ..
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
        sandbox.paused.send_replace(paused);
        Ok(())
    }

    fn start(&self, instance: &Instance) -> Result<Sandbox> {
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
        Ok(sandbox)
    }

    pub(crate) fn stop(&mut self, attempt: AttemptId) -> io::Result<()> {
        let Some(sandbox) = self.running.remove(&attempt) else {
            return Ok(());
        };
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
