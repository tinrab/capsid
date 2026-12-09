use std::{
    collections::{HashMap, VecDeque},
    num::NonZeroU64,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_cluster_protocol::Route;
use capsid_egress::{
    gateway,
    grants::{Handle, Scope},
};
use capsid_error::{Error, Result, retained_category};
use capsid_host::StateLayout;
use capsid_membership::load_membership;
use capsid_model::{
    AttemptId, Instance, InstanceId, PendingReason,
    cluster::{Role, WorkerSession},
    versions,
    worker::{CleanupState, WorkerRecord},
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::{Action, AuthorityRequest, Termination};

// Bounds each of the pending, retry, and cleaned sets in `State`.
const MAX_TRACKED: usize = 64;

const FORWARD_TIMEOUT: Duration = Duration::from_secs(2);

const RETRY_DELAY: Duration = Duration::from_millis(250);

const PENDING_TTL: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Key {
    instance: InstanceId,
    attempt: AttemptId,
    command: Option<NonZeroU64>,
}

pub(crate) enum Work {
    Launch {
        instance: InstanceId,
        attempt: AttemptId,
        command: NonZeroU64,
    },
    Cleanup {
        owner: Scope,
        proof: Termination,
    },
}

impl Work {
    fn key(&self) -> Key {
        match self {
            Self::Launch {
                instance,
                attempt,
                command,
            } => Key {
                instance: *instance,
                attempt: *attempt,
                command: Some(*command),
            },
            Self::Cleanup { owner, .. } => Key {
                instance: owner.instance,
                attempt: owner.attempt,
                command: None,
            },
        }
    }
}

struct Pending {
    deadline: Instant,
    reply: oneshot::Receiver<Result<Vec<u8>>>,
    stop: CancellationToken,
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct State {
    session: Option<WorkerSession>,
    pending: HashMap<Key, Pending>,
    cleaned: VecDeque<Key>,
    retry: HashMap<Key, Instant>,
}

pub(crate) struct Job {
    pub(crate) work: Work,
    pub(crate) session: WorkerSession,
    pub(crate) reply: oneshot::Sender<Result<Vec<u8>>>,
    pub(crate) stop: CancellationToken,
}

#[derive(Clone)]
pub struct Source {
    pub(crate) root: PathBuf,
    shared: Arc<Mutex<State>>,
    sender: mpsc::Sender<Job>,
}

pub(crate) fn unavailable() -> Error {
    PendingReason::AuthorityUnavailable.into()
}

impl Source {
    pub(crate) fn new(root: PathBuf, sender: mpsc::Sender<Job>) -> Self {
        Self {
            root,
            shared: Arc::new(Mutex::new(State {
                session: None,
                pending: HashMap::new(),
                cleaned: VecDeque::new(),
                retry: HashMap::new(),
            })),
            sender,
        }
    }

    pub(crate) fn session(&self) -> Option<WorkerSession> {
        capsid_core::sync::lock(&self.shared).session
    }

    pub fn socket(&self) -> PathBuf {
        self.root.egress_socket()
    }

    pub fn update(&self, session: Option<WorkerSession>) {
        let mut state = capsid_core::sync::lock(&self.shared);
        if state.session != session {
            state.pending.clear();
            state.cleaned.clear();
            state.retry.clear();
        }

        state.session = session;
    }

    pub fn launch(&self, instance: &Instance, command: NonZeroU64) -> Result<Handle> {
        let bytes = self.poll(Work::Launch {
            instance: instance.id,
            attempt: instance.attempt,
            command,
        })?;
        let handle: Handle = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        if handle.scope.instance != instance.id
            || handle.scope.attempt != instance.attempt
            || Some(handle.scope.node) != instance.worker
        {
            return Err(unavailable());
        }
        Ok(handle)
    }

    pub fn finish(&self, owner: Scope, proof: WorkerRecord) -> Result<()> {
        if proof.instance != owner.instance
            || proof.attempt != owner.attempt
            || proof.cleanup != CleanupState::TerminationConfirmed
        {
            return Err(unavailable());
        }

        {
            let mut state = capsid_core::sync::lock(&self.shared);
            let launch = |key: &Key| {
                key.instance == owner.instance
                    && key.attempt == owner.attempt
                    && key.command.is_some()
            };
            // Termination proof supersedes every outstanding launch delivery for
            // this attempt, including a response already waiting in its channel.
            state.pending.retain(|key, _| !launch(key));
            state.retry.retain(|key, _| !launch(key));
        }
        self.poll(Work::Cleanup {
            owner,
            proof: Termination {
                instance: proof.instance,
                attempt: proof.attempt,
                host_boot_id: proof.host_boot_id,
                supervisor: proof.supervisor,
                cleanup: proof.cleanup,
            },
        })
        .map(|_| ())
    }

    fn poll(&self, work: Work) -> Result<Vec<u8>> {
        let mut state = capsid_core::sync::lock(&self.shared);
        let session = state.session.ok_or_else(unavailable)?;
        let key = work.key();
        if key.command.is_none() && state.cleaned.contains(&key) {
            return Ok(b"null".to_vec());
        }

        let now = Instant::now();
        state.pending.retain(|_, pending| pending.deadline > now);
        state.retry.retain(|_, deadline| *deadline > now);
        if let Some(mut pending) = state.pending.remove(&key) {
            match pending.reply.try_recv() {
                Ok(Ok(bytes)) => {
                    if key.command.is_none() {
                        if state.cleaned.len() == MAX_TRACKED {
                            state.cleaned.pop_front();
                        }

                        state.cleaned.push_back(key);
                    }
                    return Ok(bytes);
                }
                Err(oneshot::error::TryRecvError::Empty) => {
                    state.pending.insert(key, pending);
                    return Err(unavailable());
                }
                Ok(Err(error)) => {
                    // Only an explicit controller rejection can end preparation.
                    // Cleanup keeps retrying until the original owner acknowledges it.
                    if key.command.is_some()
                        && let Some(code) = retained_category(&error)
                        && code.is_terminal_startup_rejection()
                    {
                        return Err(Error::new(
                            code,
                            format!("restricted network authority rejected launch ({code:?})"),
                        ));
                    }
                }
                Err(oneshot::error::TryRecvError::Closed) => {}
            }

            if state.retry.len() >= MAX_TRACKED {
                state.retry.clear();
            }

            state.retry.insert(key, now + RETRY_DELAY);
            return Err(unavailable());
        }

        if state.pending.len() >= MAX_TRACKED || state.retry.contains_key(&key) {
            return Err(unavailable());
        }

        let (reply, receiver) = oneshot::channel();
        let stop = CancellationToken::new();
        self.sender
            .try_send(Job {
                work,
                session,
                reply,
                stop: stop.clone(),
            })
            .map_err(|_| unavailable())?;
        state.pending.insert(
            key,
            Pending {
                deadline: now + PENDING_TTL,
                reply: receiver,
                stop,
            },
        );
        Err(unavailable())
    }

    pub(crate) async fn forward(
        &self,
        session: WorkerSession,
        mut action: Action,
    ) -> Result<Vec<u8>> {
        let membership = load_membership(&self.root, Role::Worker)?;
        if capsid_core::sync::lock(&self.shared).session != Some(session) {
            return Err(unavailable());
        }

        if let Action::Terminated { owner, .. } = &mut action {
            owner.cluster.get_or_insert(membership.cluster.id);
        }

        let scope = match &action {
            Action::Account { request } => Some(&request.handle.scope),
            Action::Credential { request } => Some(&request.handle.scope),
            Action::Terminated { owner, .. } => Some(owner),
            Action::Launch { .. } => None,
        };
        if scope.is_some_and(|scope| {
            scope.cluster != Some(membership.cluster.id) || scope.node != session.node
        }) {
            return Err(Error::denied(
                "network grant belongs to another enrolled owner",
            ));
        }

        let route = if matches!(&action, Action::Credential { .. }) {
            Route::EgressCredential
        } else {
            Route::Egress
        };
        let bytes = tokio::time::timeout(
            FORWARD_TIMEOUT,
            capsid_cluster_protocol::request_bytes(
                &self.root,
                &membership.cluster,
                Some(membership.credentials()),
                route,
                &AuthorityRequest {
                    version: versions::CLUSTER_PROTOCOL,
                    session,
                    action,
                },
            ),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(|error| Error::from(gateway::authority_error(error.into())))?;
        if capsid_core::sync::lock(&self.shared).session != Some(session) {
            let _erased = Zeroizing::new(bytes);
            return Err(unavailable());
        }
        Ok(bytes)
    }

    pub(crate) async fn execute(&self, session: WorkerSession, work: Work) -> Result<Vec<u8>> {
        match work {
            Work::Launch {
                instance,
                attempt,
                command,
            } => {
                self.forward(
                    session,
                    Action::Launch {
                        instance,
                        attempt,
                        command,
                    },
                )
                .await
            }
            Work::Cleanup { owner, proof } => {
                self.forward(session, Action::Terminated { owner, proof })
                    .await
            }
        }
    }
}

#[cfg(test)]
mod tests;
