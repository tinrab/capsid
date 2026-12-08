pub mod calls;
pub mod children;
pub mod gateway;

use std::{future::Future, path::Path, sync::Arc, time::Duration};

use capsid_attachment as attachment;
use capsid_authority::Commits;
use capsid_egress::{
    access::Destination,
    grants::{Allowance, Usage},
};
use capsid_error::{Error, Result};
use capsid_host::secret::Keyring;
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, LedgerId, NodeId, RequestId,
    ledger::{LedgerOperation, LedgerReply},
    logs::LogStream,
    script::{Claimed, CronClaim, HostView, LoadedVersion, MeterReport, Validation},
    time::UnixMillis,
    workload::Spec,
};
use capsid_protocol::{
    ContentDigest,
    identity::{Certificate, CertificateRequest, Token, TokenRequest},
    network::PROXY_ADDRESS,
    secrets::{CredentialValues, CredentialsRequest, SecretValues, SecretsRequest},
};
use capsid_store::{ControllerStore, Scope};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::children::{Child, ChildCommand, ChildLogs};

pub const MAX_DECISION_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestCall {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub operation: GuestOperation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestOperation {
    Ledger {
        ledger: LedgerId,

        operation: LedgerOperation,
    },

    Child(ChildOperation),

    Brokers,

    // What a script host serves; only a script host may ask.
    Script(ScriptOperation),

    // Credentials that name the calling attempt.
    Token(TokenRequest),

    Certificate(CertificateRequest),

    // The values of the secrets the attempt's spec binds.
    Secrets(SecretsRequest),

    // The credentials issuers create for the attempt.
    Credentials(CredentialsRequest),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ScriptOperation {
    List,

    Load {
        version: ContentDigest,
    },

    Validated {
        version: ContentDigest,

        validation: Validation,
    },

    Claim {
        script: String,

        claim: CronClaim,
    },

    Meters {
        report: MeterReport,
    },
}

impl GuestOperation {
    pub fn wait(&self) -> Duration {
        match self {
            Self::Ledger {
                operation: LedgerOperation::Read { wait_ms, .. },
                ..
            } => Duration::from_millis(*wait_ms).min(MAX_DECISION_WAIT),
            Self::Secrets(request) => Duration::from_millis(request.wait_ms).min(MAX_DECISION_WAIT),
            Self::Credentials(request) => {
                Duration::from_millis(request.wait_ms).min(MAX_DECISION_WAIT)
            }
            _ => Duration::ZERO,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestReply {
    Ledger(LedgerReply),

    Brokers(Vec<Broker>),

    Children(Vec<Child>),

    Child(Box<Child>),

    Logs(ChildLogs),

    Command(ChildCommand),

    Attach(Box<children::Attachment>),

    Result(capsid_protocol::GuestResult),

    Scripts(HostView),

    ScriptVersion(Box<LoadedVersion>),

    Claimed(Claimed),

    Token(Token),

    Certificate(Box<Certificate>),

    Secrets(SecretValues),

    Credentials(CredentialValues),

    Done,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Broker {
    pub name: String,

    pub url: String,

    pub upstream: Destination,

    pub methods: Vec<String>,

    pub paths: Vec<String>,

    pub usage: Usage,

    pub remaining: Allowance,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ChildOperation {
    Spawn {
        request: RequestId,

        spec: Box<Spec>,
    },

    List,

    Inspect {
        name: String,
    },

    Logs {
        name: String,

        #[serde(default)]
        replica: u16,

        #[serde(default)]
        attempt: Option<AttemptId>,

        #[serde(default)]
        stream: LogStream,

        #[serde(default)]
        offset: u64,
    },

    Exec {
        name: String,

        #[serde(default)]
        replica: u16,

        #[serde(default)]
        attempt: Option<AttemptId>,

        request: RequestId,

        #[serde(default)]
        argv: Option<Vec<String>>,
    },

    Remove {
        request: RequestId,

        name: String,
    },

    Result {
        name: String,

        #[serde(default)]
        replica: u16,

        #[serde(default)]
        attempt: Option<AttemptId>,

        #[serde(default)]
        offset: u64,
    },
}

pub fn execute(
    root: &Path,
    store: &mut ControllerStore,
    keyring: &Keyring,
    node: Option<NodeId>,
    call: &GuestCall,
    now: UnixMillis,
) -> Result<GuestReply> {
    let instance = store.find_instance(call.instance)?;
    if instance.worker != node
        || instance.attempt != call.attempt
        || instance.desired != DesiredState::Running
    {
        return Err(Error::conflict(
            "guest call does not belong to the current running attempt",
        ));
    }

    // A guest acts in its instance's project: the templates, receipts, and
    // records its calls name resolve there. Guest calls arrive unscoped, and
    // the worker's dispatch reuses the store, so the scope is put back.
    let previous = store.scope();
    store.set_scope(Scope::Project(instance.project));
    let reply = match &call.operation {
        GuestOperation::Ledger { ledger, operation } => store
            .ledger_guest(&instance, *ledger, operation, now)
            .map(GuestReply::Ledger)
            .map_err(Error::from),
        GuestOperation::Child(operation) => children::execute(root, store, &instance, operation),
        GuestOperation::Brokers => brokers(store, &instance, now).map(GuestReply::Brokers),
        GuestOperation::Script(operation) => script(store, keyring, &instance, operation, now),
        GuestOperation::Token(request) => token(store, keyring, &instance, request, now),
        GuestOperation::Certificate(request) => {
            certificate(store, keyring, &instance, request, now)
        }
        GuestOperation::Secrets(request) => store
            .deliver_secrets(keyring, &instance, request)
            .map(GuestReply::Secrets)
            .map_err(Error::from),
        GuestOperation::Credentials(request) => store
            .deliver_credentials(keyring, &instance, request, now)
            .map(GuestReply::Credentials)
            .map_err(Error::from),
    };
    store.set_scope(previous);
    reply
}

pub async fn decide_waiting<E, F, D>(
    commits: &Commits,
    call: &GuestCall,
    mut decide: D,
) -> Result<GuestReply, E>
where
    D: FnMut() -> F,
    F: Future<Output = Result<GuestReply, E>>,
{
    let deadline = Instant::now() + call.operation.wait();
    loop {
        // Subscribe first, so a commit between the read and the wait still wakes it.
        let mut changed = match call.operation {
            GuestOperation::Ledger { ledger, .. } => commits.ledger(ledger),
            // An issued credential wakes the secrets' waiters too.
            GuestOperation::Secrets(_) | GuestOperation::Credentials(_) => commits.secrets(),
            _ => return decide().await,
        };
        let reply = decide().await?;
        let unchanged = match &reply {
            GuestReply::Ledger(LedgerReply::Page(page)) => {
                page.entries.is_empty() && page.snapshot.is_none()
            }
            GuestReply::Secrets(secrets) => secrets.values.is_empty(),
            GuestReply::Credentials(credentials) => credentials.pending.is_some(),
            _ => false,
        };
        if !unchanged || Instant::now() >= deadline {
            return Ok(reply);
        }

        let _ = tokio::time::timeout_at(deadline, changed.changed()).await;
    }
}

// Decides a guest call on the leader through `decide`, then opens the
// attachment a child exec reply names on this host.
pub async fn answer<F, D>(
    commits: &Commits,
    broker: &Arc<attachment::Broker>,
    call: &GuestCall,
    decide: D,
) -> Result<GuestReply>
where
    D: FnMut() -> F,
    F: Future<Output = Result<GuestReply>>,
{
    match decide_waiting(commits, call, decide).await? {
        GuestReply::Attach(attachment) => children::attach(*attachment, broker).await,
        reply => Ok(reply),
    }
}

fn script(
    store: &mut ControllerStore,
    keyring: &Keyring,
    instance: &Instance,
    operation: &ScriptOperation,
    now: UnixMillis,
) -> Result<GuestReply> {
    // A script host gets every script of its project with its secrets, so
    // no other instance may ask.
    if !instance.spec.script_host {
        return Err(Error::denied("only a script host loads scripts"));
    }

    Ok(match operation {
        ScriptOperation::List => GuestReply::Scripts(store.script_host_view()?),
        ScriptOperation::Load { version } => GuestReply::ScriptVersion(Box::new(
            store.load_script_version(keyring, version.clone())?,
        )),
        ScriptOperation::Validated {
            version,
            validation,
        } => {
            store.observe_script_version(version.clone(), validation.error.clone(), now)?;
            GuestReply::Done
        }
        ScriptOperation::Claim { script, claim } => GuestReply::Claimed(Claimed {
            claimed: store.claim_script_cron(script, claim, now)?,
        }),
        ScriptOperation::Meters { report } => {
            store.report_script_meters(instance.attempt, report, now)?;
            GuestReply::Done
        }
    })
}

fn brokers(store: &ControllerStore, instance: &Instance, now: UnixMillis) -> Result<Vec<Broker>> {
    if instance.spec.egress.policy().is_none() {
        return Ok(Vec::new());
    }

    let grant = store
        .get_attempt_egress_grant(instance.attempt)?
        .ok_or_else(|| Error::conflict("this attempt has no network grant yet"))?;
    let inspection = store.inspect_egress_grant(grant.id, now)?;
    Ok(inspection
        .brokers
        .into_iter()
        .map(|(name, broker)| Broker {
            url: format!("http://{}/broker/{name}", PROXY_ADDRESS),
            name,
            upstream: broker.route.upstream,
            methods: broker.route.methods,
            paths: broker.route.paths,
            usage: broker.usage,
            remaining: broker.remaining,
        })
        .collect())
}

// Credentials name the calling attempt; their keys are sealed under the
// keyring.
fn token(
    store: &ControllerStore,
    keyring: &Keyring,
    instance: &Instance,
    request: &TokenRequest,
    now: UnixMillis,
) -> Result<GuestReply> {
    let root = keyring.root()?;
    Ok(GuestReply::Token(
        store.issue_identity_token(&root, instance, request, now)?,
    ))
}

fn certificate(
    store: &ControllerStore,
    keyring: &Keyring,
    instance: &Instance,
    request: &CertificateRequest,
    now: UnixMillis,
) -> Result<GuestReply> {
    let root = keyring.root()?;
    Ok(GuestReply::Certificate(Box::new(
        store.issue_identity_certificate(&root, instance, request, now)?,
    )))
}

#[cfg(test)]
mod testing;

#[cfg(test)]
mod tests;
