use std::{
    num::NonZeroU64,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_host::{StateLayout, secret::LaunchEnvironment};
use capsid_model::{
    AttemptId, Instance, InstanceId,
    cluster::{Role, WorkerSession},
};
use capsid_store::WorkerJournal;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use capsid_cluster_protocol::Route;
use capsid_error::{Error, Result};

const RETRY_DELAY: Duration = Duration::from_millis(250);

const DELIVERY_TIMEOUT: Duration = Duration::from_secs(2);

// A delivery outlives its request timeout slightly so its own error is reported.
const DELIVERY_GRACE: Duration = Duration::from_millis(250);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SecretEnvironmentRequest {
    pub(crate) session: WorkerSession,
    pub(crate) instance: InstanceId,
    pub(crate) attempt: AttemptId,
    pub(crate) command: NonZeroU64,
}

struct State {
    session: Option<WorkerSession>,
    next_request: Instant,
    error: Option<String>,
    delivery: Option<Delivery>,
}

struct Delivery {
    instance: Instance,
    session: WorkerSession,
    deadline: Instant,
    reply: tokio::sync::oneshot::Receiver<Result<LaunchEnvironment>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Delivery {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
pub(crate) struct Source {
    root: PathBuf,
    runtime: tokio::runtime::Handle,
    state: Arc<Mutex<State>>,
}

impl Source {
    pub(crate) fn create(root: PathBuf) -> Result<Self> {
        Ok(Self {
            root,
            runtime: tokio::runtime::Handle::try_current().map_err(|error| {
                Error::internal("secret delivery requires a runtime").with_source(error)
            })?,
            state: Arc::new(Mutex::new(State {
                session: None,
                next_request: Instant::now(),
                error: None,
                delivery: None,
            })),
        })
    }

    pub(crate) fn update(&self, session: Option<WorkerSession>) {
        {
            let mut state = capsid_host::lock(&self.state);
            if state.session != session
                || state
                    .delivery
                    .as_ref()
                    .is_some_and(|job| Instant::now() >= job.deadline)
            {
                state.delivery = None;
            }

            state.session = session;
        }
    }

    pub(crate) fn error(&self) -> Option<String> {
        capsid_host::lock(&self.state).error.clone()
    }

    pub(crate) fn fetch(&self, instance: &Instance) -> Result<Option<LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            return Ok(None);
        }

        let mut state = capsid_host::lock(&self.state);
        let Some(session) = state.session else {
            state.error = Some("secret launch is waiting for a current controller session".into());
            return Err(pending(
                "secret launch is waiting for a current controller session",
            ));
        };
        if let Some(mut delivery) = state.delivery.take() {
            if delivery.session != session || Instant::now() >= delivery.deadline {
                // Dropping a cancelled delivery also erases any unread environment.
            } else if delivery.instance.id != instance.id {
                state.delivery = Some(delivery);
                return Err(pending("secret delivery is busy"));
            } else if delivery.instance.attempt != instance.attempt
                || delivery.instance.spec != instance.spec
                || delivery.instance.worker != instance.worker
                || delivery.instance.desired != instance.desired
            {
                return Err(pending("secret launch intent changed during delivery"));
            } else {
                match delivery.reply.try_recv() {
                    Ok(Ok(environment)) => {
                        state.error = None;
                        return Ok(Some(environment));
                    }
                    Ok(Err(_)) | Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                        // Peer bodies and transport errors must never reach saved diagnostics.
                        state.error = Some(
                            "secret launch is waiting for authorized controller delivery".into(),
                        );
                        state.next_request = Instant::now() + RETRY_DELAY;
                        return Err(pending(
                            "secret launch is waiting for authorized controller delivery",
                        ));
                    }
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                        state.delivery = Some(delivery);
                        return Err(pending("secret launch delivery is pending"));
                    }
                }
            }
        }

        if Instant::now() < state.next_request {
            return Err(pending("secret launch is waiting to retry delivery"));
        }

        let source = self.clone();
        let selected = instance.clone();
        let (reply, response) = tokio::sync::oneshot::channel();
        let task = self.runtime.spawn(async move {
            let result =
                tokio::time::timeout(DELIVERY_TIMEOUT, source.fetch_current(session, &selected))
                    .await
                    .unwrap_or_else(|_| Err(pending("secret delivery timed out")));
            let _ = reply.send(result);
        });
        state.delivery = Some(Delivery {
            instance: instance.clone(),
            session,
            deadline: Instant::now() + DELIVERY_TIMEOUT + DELIVERY_GRACE,
            reply: response,
            task,
        });
        state.error = Some("secret launch delivery is pending".into());
        Err(pending("secret launch delivery is pending"))
    }

    async fn fetch_current(
        &self,
        session: WorkerSession,
        instance: &Instance,
    ) -> Result<LaunchEnvironment> {
        if instance.worker != Some(session.node) {
            return Err(pending("secret launch belongs to another worker"));
        }

        let root = self.root.clone();
        let selected = instance.clone();
        let (command, membership) = tokio::task::spawn_blocking(move || {
            let command =
                WorkerJournal::open(&root.worker_db())?.accepted_execution_command(&selected)?;
            let membership = capsid_membership::load_membership(&root, Role::Worker)?;
            Ok::<_, Error>((command, membership))
        })
        .await??;
        let request = SecretEnvironmentRequest {
            session,
            instance: instance.id,
            attempt: instance.attempt,
            command,
        };
        let bytes = Zeroizing::new(
            capsid_cluster_protocol::request_bytes(
                &self.root,
                &membership.cluster,
                Some(membership.credentials()),
                Route::SecretEnvironment,
                &request,
            )
            .await?,
        );
        let environment = capsid_host::secret::decode_launch_environment(
            &bytes,
            instance.id,
            instance.attempt,
            &instance.spec,
        )?;
        let root = self.root.clone();
        let selected = instance.clone();
        let current = tokio::task::spawn_blocking(move || {
            WorkerJournal::open(&root.worker_db())?.accepted_execution_command(&selected)
        })
        .await??;
        if current != command {
            return Err(pending("secret launch command changed during delivery"));
        }
        Ok(environment)
    }
}

fn pending(message: &'static str) -> Error {
    Error::busy(message)
}
