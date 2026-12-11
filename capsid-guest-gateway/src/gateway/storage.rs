use std::{os::unix::net::UnixStream as StdUnixStream, sync::Arc, time::Duration};

use axum::{
    Json,
    body::{self, Body},
    extract::{Path, State},
    http::{self, Method, StatusCode, header},
    response::Response,
};
use capsid_attempt::local_channel;
use capsid_durable_storage::Caller;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{DurableClassId, durable::StoredState, private_network::Seat};
use capsid_protocol::{
    durable::{
        Acknowledged, AlarmQuery, Commit, MAX_ENCODED_COMMIT_BYTES, ObjectQuery, SEQUENCE_HEADER,
        SandboxSeat, StoredAlarm,
    },
    forwarding,
    guest::ALARM_DELIVERY_PATH,
    ports,
};
use serde::Deserialize;
use tokio::{fs::File, io, net::UnixStream, task, time};
use tokio_util::io::ReaderStream;

use crate::{
    durables,
    gateway::{
        Context,
        routes::{Parameters, parameters},
    },
};

const ALARM_BUFFER_BYTES: usize = 64 * 1024;

// As much of an alarm's answer as the worker reads before it lets go.
const ALARM_BODY_BYTES: usize = 64 * 1024;

// The attempt behind the request, which must own the shard it names. The
// worker answers from its own copy and the shard's other replicas, without
// the controller.
fn caller(context: &Context) -> Caller {
    let instance = &context.attempt.instance;
    Caller {
        instance: instance.id,
        attempt: instance.attempt,
        project: instance.project,
    }
}

pub(crate) async fn commit(
    State(context): State<Arc<Context>>,
    body: Body,
) -> Result<Json<Acknowledged>> {
    let limit = usize::try_from(MAX_ENCODED_COMMIT_BYTES)?;
    let bytes = body::to_bytes(body, limit).await.map_err(|error| {
        Error::invalid(format!(
            "a commit holds at most {MAX_ENCODED_COMMIT_BYTES} bytes"
        ))
        .with_source(error)
    })?;
    let commit = Commit::decode(&bytes)?;
    let shards = &context.gateway.shards;
    // A durable sandbox commits its own key; a script host, the objects of
    // the shards it owns.
    let acknowledged = match shards.seat(context.attempt.instance.id) {
        Some(seat) => shards.commit_object(&seat, commit).await?,
        None => shards.commit(caller(&context), commit).await?,
    };
    Ok(Json(acknowledged))
}

// The key, class, and shard of the durable sandbox that asks, once its
// worker knows it as the key's.
pub(crate) async fn seat(State(context): State<Arc<Context>>) -> Result<Json<SandboxSeat>> {
    let seat = context
        .gateway
        .shards
        .sandbox_seat(context.attempt.instance.id)
        .await?;
    Ok(Json(seat))
}

fn sandbox(context: &Context) -> Result<Seat> {
    context
        .gateway
        .shards
        .seat(context.attempt.instance.id)
        .ok_or_else(|| Error::not_found("this sandbox is no durable's with storage on this worker"))
}

// The database of the asking sandbox's key, once its worker claimed the key
// at the replicas, which fences the key's older sandboxes; or 404 with the
// sequence the next commit follows.
pub(crate) async fn database(State(context): State<Arc<Context>>) -> Result<Response> {
    let seat = sandbox(&context)?;
    let loaded = context.gateway.shards.object(&seat).await?;
    let builder = Response::builder()
        .header(SEQUENCE_HEADER, loaded.sequence)
        .header(header::CONTENT_TYPE, "application/octet-stream");
    let response = match loaded.file {
        Some(file) => builder
            .status(StatusCode::OK)
            .header(header::CONTENT_LENGTH, file.data.len())
            .body(Body::from(file.data)),
        None => builder.status(StatusCode::NOT_FOUND).body(Body::empty()),
    };
    response.map_err(|error| Error::internal("durable database response failed").with_source(error))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NotedAlarm {
    time: Option<u64>,
}

// Notes the alarm that the asking sandbox's storage holds as it opens, for
// the leader, which starts a stopped sandbox for it.
pub(crate) async fn note_alarm(
    State(context): State<Arc<Context>>,
    Json(alarm): Json<NotedAlarm>,
) -> Result<StatusCode> {
    let seat = sandbox(&context)?;
    context.gateway.shards.keys().alarm(&seat, alarm.time);
    Ok(StatusCode::NO_CONTENT)
}

// Delivers the asking sandbox's due alarm to its class port, in turn with
// its requests, and answers with the application's status.
pub(crate) async fn deliver_alarm(State(context): State<Arc<Context>>) -> Result<StatusCode> {
    let seat = sandbox(&context)?;
    let _turn = context.gateway.shards.keys().enter(&seat).await?;
    let (root, instance) = (
        context.gateway.root.clone(),
        context.attempt.instance.clone(),
    );
    let port = seat.port;
    let guest = task::spawn_blocking(move || -> Result<StdUnixStream> {
        let attempt = instance.attempt;
        let mut wire = local_channel(&root, &instance)?
            .connect(ports::FORWARDING, forwarding::CONNECT_TIMEOUT)?;
        capsid_protocol::write_frame(&mut wire, &forwarding::Request::new(attempt, port))?;
        let response: forwarding::Response = capsid_protocol::read_frame(&mut wire)?;
        response.verify(attempt)?;
        let socket: StdUnixStream = wire.into_socket().into();
        socket.set_read_timeout(None)?;
        socket.set_write_timeout(None)?;
        socket.set_nonblocking(true)?;
        Ok(socket)
    })
    .await??;
    // The guest's port speaks forwarding frames; the request goes in as
    // bytes at the other end of a pipe.
    let (raw, mut relay) = io::duplex(ALARM_BUFFER_BYTES);
    let mut guest = UnixStream::from_std(guest)?;
    tokio::spawn(async move {
        let _ = net::relay_framed(&mut relay, &mut guest).await;
    });
    let request = http::Request::builder()
        .method(Method::POST)
        .uri(ALARM_DELIVERY_PATH)
        .header(header::HOST, "localhost")
        .header(header::CONTENT_LENGTH, 0)
        .body(Body::empty())
        .map_err(|error| Error::internal("an alarm request failed").with_source(error))?;
    // A run longer than the project's ceiling counts as failed, and the
    // alarm is tried again.
    let run = async {
        let response = durables::send(Box::new(raw), request).await?;
        let status = response.status();
        // The answer is read to its end, so the application sees the
        // request done.
        let _ = body::to_bytes(Body::new(response.into_body()), ALARM_BODY_BYTES).await;
        Ok::<_, Error>(StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY))
    };
    match time::timeout(Duration::from_millis(seat.limits.alarm_ms), run).await {
        Ok(status) => status,
        Err(_) => Ok(StatusCode::GATEWAY_TIMEOUT),
    }
}

// An object's database file, with the sequence of its last commit, once the
// owner's worker has claimed the shard's generation at its replicas.
pub(crate) async fn object(
    State(context): State<Arc<Context>>,
    Path((class, key)): Path<(DurableClassId, String)>,
    query: Parameters<ObjectQuery>,
) -> Result<Response> {
    let query = parameters(query)?;
    let read = context
        .gateway
        .shards
        .read(caller(&context), class, &key, query.shard, query.generation)
        .await?;
    let Some(stored) = read else {
        return Err(Error::not_found(format!(
            "durable {class}/{key} has stored nothing"
        )));
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, stored.length)
        .header(SEQUENCE_HEADER, stored.sequence)
        .body(Body::from_stream(ReaderStream::new(File::from_std(
            stored.file,
        ))))
        .map_err(|error| Error::internal("durable object response failed").with_source(error))
}

// What the worker keeps of an object, for `capsid durable inspect`: none
// before its first commit.
pub(crate) async fn object_state(
    State(context): State<Arc<Context>>,
    Path((class, key)): Path<(DurableClassId, String)>,
    query: Parameters<ObjectQuery>,
) -> Result<Json<Option<StoredState>>> {
    let query = parameters(query)?;
    let state = context
        .gateway
        .shards
        .describe(caller(&context), class, &key, query.shard, query.generation)
        .await?;
    Ok(Json(state))
}

// The alarms of a shard's objects, from the worker's index, once the owner's
// worker has claimed the shard's generation.
pub(crate) async fn alarms(
    State(context): State<Arc<Context>>,
    query: Parameters<AlarmQuery>,
) -> Result<Json<Vec<StoredAlarm>>> {
    let query = parameters(query)?;
    let alarms = context
        .gateway
        .shards
        .alarms(caller(&context), query.class, query.shard, query.generation)
        .await?;
    Ok(Json(alarms))
}
