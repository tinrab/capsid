use std::{collections::BTreeSet, sync::Arc, time::Duration};

use capsid_artifact::payload;
use capsid_attachment::{Broker, Target};
use capsid_authority::Commits;
use capsid_cluster_protocol::{Call, Route};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{MAX_DECISION_WAIT, children};
use capsid_host::StateRoot;
use capsid_model::{
    CallId, FunctionId,
    cluster::WorkerSession,
    edge::calls::{Reply, RouteCall, Step},
    function::{AnswersRequest, StreamRequest, SubmitRequest},
    time::UnixMillis,
};
use capsid_store::{ControllerStore, Readable, Scope};
use capsid_workload::functions;
use serde::{Deserialize, Serialize};
use tokio::time::{self, Instant};

// A stream's end and the end of its call are a moment apart.
const STREAM_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RouteCallRequest {
    pub session: WorkerSession,
    pub call: RouteCall,
}

impl Call for RouteCallRequest {
    type Reply = Reply;

    fn route(&self) -> Route {
        Route::Edge
    }
}

pub(crate) enum Decision {
    Reply(Reply),

    // The worker that runs the call has the stream.
    Worker(Box<Target>, StreamRequest),
}

// The caller acts in the route's project, and sees only its own calls.
pub(crate) fn decide(
    root: &StateRoot,
    store: &mut ControllerStore,
    call: &RouteCall,
    now: UnixMillis,
) -> Result<Decision> {
    let (project, function) = store.routed_function(call.route)?;
    if function.id != call.function {
        return Err(Error::not_found("the route leads to another function"));
    }

    let scope = store.scope();
    store.set_scope(Scope::Project(project));
    store.set_actor(Some(call.caller.clone()));
    let decided = take(root, store, function.id, call, now);
    store.set_actor(None);
    store.set_scope(scope);
    decided
}

fn take(
    root: &StateRoot,
    store: &mut ControllerStore,
    function: FunctionId,
    call: &RouteCall,
    now: UnixMillis,
) -> Result<Decision> {
    let readable = Readable::Own(call.caller.clone());
    let one = |call: CallId| BTreeSet::from([call]);
    Ok(Decision::Reply(match &call.step {
        // The call itself comes later, so it is checked here too.
        Step::KeepPart(part) => {
            store.admit_part(function)?;
            Reply::Kept(payload::keep_part(root, part)?)
        }
        Step::Submit(new) => {
            let request = SubmitRequest {
                calls: vec![(**new).clone()],
                keep_ms: None,
                batch: false,
            };
            functions::submit(root, store, function, request, now)?;
            Reply::Done
        }
        Step::Answer { call, .. } => {
            let request = AnswersRequest {
                calls: one(*call),
                ..AnswersRequest::default()
            };
            let answers = functions::answers(root, store, function, &request, &readable, now)?;
            Reply::Answer(answers.into_iter().next().map(Box::new))
        }
        Step::Received { call } => {
            store.forget_calls(function, &one(*call), &readable)?;
            Reply::Done
        }
        Step::Stream(request) => {
            match functions::follow(root, store, function, request, &readable, now)? {
                functions::Step::Page(page) => Reply::Stream(page),
                functions::Step::Worker(place) => {
                    // The function may belong to a project above the route's.
                    store.set_scope(Scope::All);
                    let target = children::stream_target(root, store, place, now)?;
                    return Ok(Decision::Worker(Box::new(target), request.clone()));
                }
            }
        }
        Step::ResultPart(request) => Reply::Part(functions::result_part(
            root, store, function, request, &readable,
        )?),
        Step::Cancel { call } => {
            store.cancel_calls(function, &one(*call), &readable, now)?;
            Reply::Done
        }
    }))
}

// Decides until there is something to say, or the edge has waited long enough.
pub(crate) async fn answer<F>(
    commits: &Commits,
    broker: &Arc<Broker>,
    call: &RouteCall,
    mut decide: impl FnMut() -> F,
) -> Result<Reply>
where
    F: Future<Output = Result<Decision>>,
{
    let wait_ms = match &call.step {
        Step::Answer { wait_ms, .. } => *wait_ms,
        Step::Stream(request) => request.wait_ms,
        _ => 0,
    };
    let deadline = Instant::now() + Duration::from_millis(wait_ms).min(MAX_DECISION_WAIT);
    loop {
        // Subscribe first, so a commit between the read and the wait still wakes it.
        let mut changes = commits.calls(call.function);
        let (reply, retry) = match decide().await? {
            Decision::Reply(reply) => (reply, deadline),
            Decision::Worker(target, request) => {
                let page = children::read_stream(broker, *target, &request).await?;
                let soon = Instant::now() + STREAM_INTERVAL;
                (Reply::Stream(page), deadline.min(soon))
            }
        };
        let unchanged = match &reply {
            Reply::Answer(answer) => answer.is_none(),
            Reply::Stream(page) => page.data.is_empty() && page.ended.is_none(),
            _ => false,
        };
        if !unchanged || Instant::now() >= deadline {
            return Ok(reply);
        }

        let _ = time::timeout_at(retry, changes.changed()).await;
    }
}
