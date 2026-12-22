use std::{sync::Arc, time::Duration};

use axum::{
    Json,
    body::Body,
    extract::{Path, State},
};
use capsid_model::{
    CustomObjectId,
    kind::{
        CustomObject, MAX_WORK_WAIT_MS, PutFinalizerRequest, PutStatusRequest, Work, WorkClaim,
    },
};

use crate::{
    GuestOperation, KindOperation,
    gateway::{
        Context, MAX_COMMAND_BYTES, ask,
        request::{Reply, deadline, json_body, long_poll},
    },
};

// The largest status, with room for the rest of its request.
const MAX_STATUS_REQUEST_BYTES: usize = 2 * MAX_COMMAND_BYTES;

// The objects of a kind that the caller reconciles, waiting while none
// changed: a script host names the script it acts for, and any other sandbox
// acts for its workload.
pub(crate) async fn work(
    State(context): State<Arc<Context>>,
    Path(kind): Path<String>,
    body: Body,
) -> Reply<Work> {
    let claim: WorkClaim = json_body(body, MAX_COMMAND_BYTES, "invalid work claim").await?;
    let deadline = deadline(claim.wait_ms.min(MAX_WORK_WAIT_MS));
    let context = &*context;
    let work = long_poll(
        deadline,
        Duration::ZERO,
        |wait_ms| {
            let operation = KindOperation::Work {
                kind: kind.clone(),
                claim: WorkClaim {
                    wait_ms,
                    ..claim.clone()
                },
            };
            ask::<Work>(context, GuestOperation::Kind(operation))
        },
        |work| !work.held || !work.objects.is_empty() || work.more,
    )
    .await?;
    Ok(Json(work))
}

pub(crate) async fn status(
    State(context): State<Arc<Context>>,
    Path((kind, object)): Path<(String, CustomObjectId)>,
    body: Body,
) -> Reply<CustomObject> {
    let status: PutStatusRequest =
        json_body(body, MAX_STATUS_REQUEST_BYTES, "invalid status").await?;
    let operation = KindOperation::Status {
        kind,
        object,
        status,
    };
    Ok(Json(ask(&context, GuestOperation::Kind(operation)).await?))
}

pub(crate) async fn finalizer(
    State(context): State<Arc<Context>>,
    Path((kind, object)): Path<(String, CustomObjectId)>,
    body: Body,
) -> Reply<CustomObject> {
    let finalizer: PutFinalizerRequest =
        json_body(body, MAX_COMMAND_BYTES, "invalid finalizer").await?;
    let operation = KindOperation::Finalizer {
        kind,
        object,
        finalizer,
    };
    Ok(Json(ask(&context, GuestOperation::Kind(operation)).await?))
}
