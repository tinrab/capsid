use std::sync::Arc;

use axum::{
    Json,
    body::{self, Body},
    extract::{Path, State},
    http::{StatusCode, header},
    response::Response,
};
use capsid_durable_storage::Caller;
use capsid_error::{Error, Result};
use capsid_model::DurableClassId;
use capsid_protocol::durable::{
    Acknowledged, AlarmQuery, Commit, MAX_ENCODED_COMMIT_BYTES, ObjectQuery, SEQUENCE_HEADER,
    StoredAlarm,
};
use tokio::fs::File;
use tokio_util::io::ReaderStream;

use crate::gateway::{
    Context,
    routes::{Parameters, parameters},
};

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
    let acknowledged = context
        .gateway
        .shards
        .commit(caller(&context), commit)
        .await?;
    Ok(Json(acknowledged))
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
