mod otlp;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    net::SocketAddr,
    time::{Duration, Instant},
};

use capsid_attempt::{logs::Exported, network::is_public};
use capsid_cluster_protocol::{Call, Route};
use capsid_core::{
    ErrorReport as _,
    diagnostic::{self, Level, Repeated},
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, secret::Keyring};
use capsid_membership::MemberLink;
use capsid_model::{
    AttemptId, InstanceId, ObservedState, ProjectId,
    cluster::WorkerSession,
    logs::{LogStream, RetainedLog, Sink},
    project::Policy,
    time::UnixMillis,
    worker::{CleanupState, WorkerRecord},
};
use capsid_store::{ControllerStore, OpenSink};
use capsid_worker_journal::WorkerJournal;
use reqwest::{Client, StatusCode, Url, redirect};
use serde::{Deserialize, Serialize};
use tokio::{
    net,
    sync::watch,
    task::{self, JoinError, JoinSet},
    time,
};

pub(crate) use otlp::Source;

const PASS_INTERVAL: Duration = Duration::from_secs(1);

// How soon a worker hears of a sink that changed.
const REFRESH_INTERVAL: Duration = Duration::from_secs(15);

const SEND_TIMEOUT: Duration = Duration::from_secs(15);

const FIRST_RETRY_DELAY: Duration = Duration::from_secs(2);

const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

const MAX_BATCH_BYTES: usize = bytes_usize(512 * KIB);

// The start of a line that isn't finished, which may be a progress bar.
const MAX_OPEN_BYTES: u64 = 16 * KIB;

const MAX_ASKED: usize = 1024;

// Asks where the logs of instances go.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LogSinksRequest {
    pub session: WorkerSession,

    pub instances: BTreeSet<InstanceId>,
}

// It holds secrets, so it is neither printed nor stored.
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LogSinks {
    pub sources: BTreeMap<InstanceId, Source>,

    pub sinks: BTreeMap<ProjectId, SinkAccess>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SinkAccess {
    pub url: String,

    pub headers: BTreeMap<String, String>,

    pub policy: Policy,
}

impl Call for LogSinksRequest {
    type Reply = LogSinks;

    fn route(&self) -> Route {
        Route::LogSinks
    }
}

fn opened(sink: OpenSink) -> Result<SinkAccess> {
    let mut headers = BTreeMap::new();
    for (name, value) in sink.headers {
        let value = str::from_utf8(value.expose())
            .map_err(|error| {
                Error::invalid(format!("the secret for the header {name} is not text"))
                    .with_source(error)
            })?
            .trim_end()
            .to_owned();
        headers.insert(name, value);
    }
    Ok(SinkAccess {
        url: sink.url,
        headers,
        policy: sink.policy,
    })
}

pub(crate) fn find(
    store: &ControllerStore,
    keyring: &Keyring,
    request: &LogSinksRequest,
) -> Result<LogSinks> {
    if request.instances.len() > MAX_ASKED {
        return Err(Error::invalid("too many instances"));
    }

    let mut found = LogSinks::default();
    for instance in &request.instances {
        if let Some(source) = store.get_log_source(request.session.node, *instance)? {
            found.sources.insert(
                *instance,
                Source {
                    sink: source.sink,
                    project: source.project,
                    owner: source.owner,
                    instance: source.instance,
                },
            );
        }
    }

    let projects: BTreeSet<ProjectId> = found.sources.values().map(|source| source.sink).collect();
    for project in projects {
        // One that can't be used now keeps its logs waiting, and no others.
        match store
            .open_log_sink(keyring, project)
            .map_err(Error::from)
            .and_then(|sink| sink.map(opened).transpose())
        {
            Ok(Some(sink)) => {
                found.sinks.insert(project, sink);
            }
            Ok(None) => {}
            Err(error) => {
                diagnostic::warning!("log sink of project {project}: {}", error.report());
            }
        }
    }
    Ok(found)
}

// The output of an attempt that goes to a sink.
struct Followed {
    record: WorkerRecord,

    source: Source,

    // Everything before it was taken by the sink.
    offset: u64,

    sending: bool,
}

struct Destination {
    access: SinkAccess,

    retry_at: Option<Instant>,

    delay: Duration,

    failure: Repeated,
}

// A batch on its way, with how far it takes each attempt.
struct Sending {
    sink: ProjectId,

    offsets: Vec<(AttemptId, u64)>,
}

struct Exporter {
    root: StateRoot,

    link: MemberLink,

    session: watch::Receiver<Option<WorkerSession>>,

    followed: BTreeMap<AttemptId, Followed>,

    sinks: BTreeMap<ProjectId, Destination>,

    asked_at: Option<Instant>,

    posts: JoinSet<Result<()>>,

    sending: HashMap<task::Id, Sending>,

    failure: Repeated,
}

pub(crate) fn start(
    root: StateRoot,
    link: MemberLink,
    session: watch::Receiver<Option<WorkerSession>>,
) -> ServiceTask<Error> {
    let mut exporter = Exporter::new(root, link, session);
    ServiceTask::spawn("log export", move |stop| async move {
        loop {
            tokio::select! {
                () = stop.cancelled() => return Ok(()),
                Some(posted) = exporter.posts.join_next_with_id() => {
                    exporter.settle(posted);
                    continue;
                }
                () = time::sleep(PASS_INTERVAL) => {}
            }

            let failure = exporter.pass().await.err();
            exporter.failure.update(
                "log export",
                failure.map(|error| error.report().to_string()),
            );
        }
    })
}

impl Exporter {
    fn new(
        root: StateRoot,
        link: MemberLink,
        session: watch::Receiver<Option<WorkerSession>>,
    ) -> Self {
        Self {
            root,
            link,
            session,
            followed: BTreeMap::new(),
            sinks: BTreeMap::new(),
            asked_at: None,
            posts: JoinSet::new(),
            sending: HashMap::new(),
            failure: Repeated::at(Level::Warning),
        }
    }

    async fn pass(&mut self) -> Result<()> {
        let mut records = BTreeMap::new();
        for record in WorkerJournal::open(&self.root.worker_db())?.list_attempts()? {
            if record.cleanup != CleanupState::ResourcesRemoved
                && self.root.attempt(record.attempt).try_exists()?
            {
                records.insert(record.attempt, record);
            }
        }

        self.followed
            .retain(|attempt, followed| followed.sending || records.contains_key(attempt));
        self.assign(records).await?;

        let sinks: Vec<ProjectId> = self.sinks.keys().copied().collect();
        for sink in sinks {
            self.send(sink)?;
        }
        Ok(())
    }

    // Finds out where the output of new attempts goes, and now and then whether
    // that has changed.
    async fn assign(&mut self, records: BTreeMap<AttemptId, WorkerRecord>) -> Result<()> {
        let mut open = BTreeMap::new();
        let mut unknown = false;
        for (attempt, record) in records {
            if let Some(followed) = self.followed.get_mut(&attempt) {
                followed.record.clone_from(&record);
            } else {
                match Exported::load(&self.root, attempt)? {
                    Some(Exported { ended: true, .. }) => continue,
                    Some(Exported { offset: None, .. }) if ended(&record) => {
                        Exported::nowhere(true).store(&self.root, attempt)?;
                        continue;
                    }
                    Some(Exported { offset: None, .. }) => {}
                    Some(_) | None => unknown = true,
                }
            }

            open.insert(attempt, record);
        }

        let due = self
            .asked_at
            .is_none_or(|at| at.elapsed() >= REFRESH_INTERVAL);
        if open.is_empty() || !unknown && !due {
            return Ok(());
        }

        let Some(session) = *self.session.borrow() else {
            return Ok(());
        };
        let instances: BTreeSet<InstanceId> = open.values().map(|record| record.instance).collect();
        let instances: Vec<InstanceId> = instances.into_iter().collect();
        let mut found = LogSinks::default();
        for asked in instances.chunks(MAX_ASKED) {
            let request = LogSinksRequest {
                session,
                instances: asked.iter().copied().collect(),
            };
            let answer = self.link.call(&request).await?;
            found.sources.extend(answer.sources);
            found.sinks.extend(answer.sinks);
        }

        self.asked_at = Some(Instant::now());
        for (attempt, record) in open {
            let Some(source) = found.sources.get(&record.instance) else {
                self.followed.remove(&attempt);
                Exported::nowhere(ended(&record)).store(&self.root, attempt)?;
                continue;
            };
            if let Some(followed) = self.followed.get_mut(&attempt) {
                followed.source = source.clone();
                continue;
            }

            let offset = Exported::load(&self.root, attempt)?.and_then(|exported| exported.offset);
            self.followed.insert(
                attempt,
                Followed {
                    record,
                    source: source.clone(),
                    offset: offset.unwrap_or(0),
                    sending: false,
                },
            );
        }

        self.sinks
            .retain(|project, _| found.sinks.contains_key(project));
        for (project, access) in found.sinks {
            match self.sinks.get_mut(&project) {
                Some(known) if known.access == access => {}
                _ => {
                    let destination = Destination {
                        access,
                        retry_at: None,
                        delay: FIRST_RETRY_DELAY,
                        failure: Repeated::at(Level::Warning),
                    };
                    self.sinks.insert(project, destination);
                }
            }
        }
        Ok(())
    }

    fn send(&mut self, sink: ProjectId) -> Result<()> {
        let Some(destination) = self.sinks.get(&sink) else {
            return Ok(());
        };
        let busy = self
            .followed
            .values()
            .any(|followed| followed.sending && followed.source.sink == sink);
        if busy || destination.retry_at.is_some_and(|at| at > Instant::now()) {
            return Ok(());
        }

        let mut batch = otlp::Batch::new(UnixMillis::now());
        let mut offsets = Vec::new();
        for (attempt, followed) in &mut self.followed {
            if followed.source.sink != sink {
                continue;
            }

            if batch.bytes() >= MAX_BATCH_BYTES {
                break;
            }

            let path = self.root.attempt(*attempt).log(LogStream::Application);
            let log: RetainedLog = capsid_host::read_json_optional(&path)?.unwrap_or_default();
            let ended = ended(&followed.record);
            let taken = take(&log, followed.offset, ended);
            if taken.next > followed.offset {
                batch.add(*attempt, &followed.record, &followed.source, &taken);
                followed.sending = true;
                offsets.push((*attempt, taken.next));
            } else if ended {
                Exported::until(followed.offset, true).store(&self.root, *attempt)?;
            }
        }

        if !offsets.is_empty() {
            let access = destination.access.clone();
            let post = self.posts.spawn(async move {
                time::timeout(SEND_TIMEOUT, post(&access, batch.encode()))
                    .await
                    // Busy rather than timed out, so that `settle` keeps the lines.
                    .map_err(|error| {
                        Error::busy("the log sink did not answer in time").with_source(error)
                    })?
            });
            self.sending.insert(post.id(), Sending { sink, offsets });
        }
        Ok(())
    }

    fn settle(&mut self, posted: Result<(task::Id, Result<()>), JoinError>) {
        let (post, result) = posted.unwrap_or_else(|error| {
            let post = error.id();
            // Busy, so that the lines are kept.
            (
                post,
                Err(Error::busy("sending the lines stopped").with_source(error)),
            )
        });
        let Some(Sending { sink, offsets }) = self.sending.remove(&post) else {
            return;
        };
        let refused = matches!(&result, Err(error) if !error.is_busy());
        for (attempt, offset) in offsets {
            let Some(followed) = self.followed.get_mut(&attempt) else {
                continue;
            };
            followed.sending = false;
            // What a sink doesn't want, it won't want later either.
            if result.is_ok() || refused {
                followed.offset = offset;
                if let Err(error) = Exported::until(offset, false).store(&self.root, attempt) {
                    diagnostic::warning!("log export of {attempt}: {}", error.report());
                }
            }
        }

        let Some(destination) = self.sinks.get_mut(&sink) else {
            return;
        };
        if result.is_ok() {
            destination.retry_at = None;
            destination.delay = FIRST_RETRY_DELAY;
        } else {
            destination.retry_at = Some(Instant::now() + destination.delay);
            destination.delay = (destination.delay * 2).min(MAX_RETRY_DELAY);
        }

        destination.failure.update(
            &format!("log sink of project {sink}"),
            result.err().map(|error| error.report().to_string()),
        );
    }
}

fn ended(record: &WorkerRecord) -> bool {
    record.observed.ended() || matches!(record.observed, ObservedState::Removed)
}

// Whole lines of a log from an offset on.
pub(crate) struct Taken {
    pub text: Vec<u8>,

    // Output that was gone before anyone read it.
    pub lost: u64,

    pub next: u64,
}

fn take(log: &RetainedLog, offset: u64, ended: bool) -> Taken {
    let start = offset.max(log.start).min(log.end);
    let index = usize::try_from(start - log.start)
        .map_or(log.bytes.len(), |index| index.min(log.bytes.len()));
    let rest = &log.bytes[index..];
    let whole = rest
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |end| end + 1);
    let open = len_u64(rest.len() - whole);
    let text = if ended || open > MAX_OPEN_BYTES {
        rest
    } else {
        &rest[..whole]
    };
    let lost = start.saturating_sub(offset);
    Taken {
        text: text.to_vec(),
        // A gap is told with the line after it.
        lost: if text.is_empty() { 0 } else { lost },
        next: if text.is_empty() {
            offset
        } else {
            start + len_u64(text.len())
        },
    }
}

// The address to connect to, if the sink's project may have Capsid do so.
async fn allowed(url: &Url, policy: &Policy) -> Result<SocketAddr> {
    let host = url
        .host_str()
        .ok_or_else(|| Error::invalid("the log sink has no host"))?
        .trim_matches(['[', ']']);
    let port = url
        .port_or_known_default()
        .ok_or_else(|| Error::invalid("the log sink has no port"))?;
    let address = net::lookup_host((host, port))
        .await
        .map_err(|error| Error::busy(format!("could not resolve {host}")).with_source(error))?
        .next()
        .ok_or_else(|| Error::busy(format!("{host} has no address")))?;
    if !policy.allows_destination(host, port, is_public(address.ip())?) {
        // The policy may change, so the logs wait.
        return Err(Error::busy(format!(
            "the project's profile does not let Capsid connect to {host}:{port}"
        )));
    }
    Ok(address)
}

async fn post(access: &SinkAccess, body: Vec<u8>) -> Result<()> {
    let url = Sink::parse(&access.url)?;
    let address = allowed(&url, &access.policy).await?;
    let mut client = Client::builder()
        .redirect(redirect::Policy::none())
        .no_proxy()
        .pool_max_idle_per_host(0);
    if let Some(host) = url.domain() {
        // The address that was checked, so that a second lookup changes nothing.
        client = client.resolve(host, address);
    }

    let mut request = client
        .build()
        .map_err(unreachable)?
        .post(url)
        .header("content-type", "application/json")
        .body(body);
    for (name, value) in &access.headers {
        request = request.header(name, value);
    }

    let status = request.send().await.map_err(unreachable)?.status();
    if status.is_success() {
        return Ok(());
    }

    if status.is_server_error()
        || matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
        )
    {
        return Err(Error::busy(format!("the log sink answered {status}")));
    }
    Err(Error::conflict(format!(
        "the log sink answered {status}, so these lines are dropped"
    )))
}

fn unreachable(error: reqwest::Error) -> Error {
    Error::busy("the log sink can't be reached").with_source(error.without_url())
}

#[cfg(test)]
mod tests;
