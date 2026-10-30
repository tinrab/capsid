//! Fetch launch values on demand without retaining them in the worker journal.

use std::{
    io,
    num::NonZeroU64,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::sessions::Session;
use crate::{
    domain::{AttemptId, Instance, InstanceId},
    secrets::LaunchEnvironment,
    store::WorkerJournal,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub session: Session,
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub command: NonZeroU64,
}

struct State {
    session: Option<Session>,
    next_request: Instant,
    error: Option<String>,
    delivery: Option<Delivery>,
}

struct Delivery {
    instance: Instance,
    session: Session,
    deadline: Instant,
    reply: tokio::sync::oneshot::Receiver<io::Result<LaunchEnvironment>>,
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
    pub(crate) fn create(root: PathBuf) -> io::Result<Self> {
        Ok(Self {
            root,
            runtime: tokio::runtime::Handle::try_current().map_err(io::Error::other)?,
            state: Arc::new(Mutex::new(State {
                session: None,
                next_request: Instant::now(),
                error: None,
                delivery: None,
            })),
        })
    }

    pub(crate) fn update(&self, session: Option<Session>) {
        if let Ok(mut state) = self.state.lock() {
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
        self.state.lock().ok().and_then(|state| state.error.clone())
    }

    pub(crate) fn fetch(&self, instance: &Instance) -> io::Result<Option<LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            return Ok(None);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| pending("secret source is unavailable"))?;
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
                        state.next_request = Instant::now() + Duration::from_millis(250);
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
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                source.fetch_current(session, &selected),
            )
            .await
            .unwrap_or_else(|_| Err(pending("secret delivery timed out")));
            let _ = reply.send(result);
        });
        state.delivery = Some(Delivery {
            instance: instance.clone(),
            session,
            deadline: Instant::now() + Duration::from_millis(2250),
            reply: response,
            task,
        });
        state.error = Some("secret launch delivery is pending".into());
        Err(pending("secret launch delivery is pending"))
    }

    async fn fetch_current(
        &self,
        session: Session,
        instance: &Instance,
    ) -> io::Result<LaunchEnvironment> {
        if instance.worker != Some(session.node) {
            return Err(pending("secret launch belongs to another worker"));
        }
        let root = self.root.clone();
        let selected = instance.clone();
        let (command, membership) = tokio::task::spawn_blocking(move || {
            let command = WorkerJournal::open(&root.join("worker.db"))
                .map_err(io::Error::other)?
                .accepted_execution_command(&selected)?;
            let membership = super::worker::load_membership(&root)?;
            Ok::<_, io::Error>((command, membership))
        })
        .await
        .map_err(io::Error::other)??;
        let request = Request {
            session,
            instance: instance.id,
            attempt: instance.attempt,
            command,
        };
        let bytes = Zeroizing::new(
            super::transport::request_bytes(
                &membership.cluster,
                Some((&membership.certificate.certificate, &membership.key)),
                axum::http::Method::POST,
                "/worker/v1/secret-environment",
                &request,
            )
            .await?,
        );
        let environment = crate::secrets::decode_launch_environment(
            &bytes,
            instance.id,
            instance.attempt,
            &instance.spec,
        )?;
        let root = self.root.clone();
        let selected = instance.clone();
        let current = tokio::task::spawn_blocking(move || {
            WorkerJournal::open(&root.join("worker.db"))
                .map_err(io::Error::other)?
                .accepted_execution_command(&selected)
        })
        .await
        .map_err(io::Error::other)??;
        if current != command {
            return Err(pending("secret launch command changed during delivery"));
        }
        Ok(environment)
    }
}

fn pending(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, message)
}
