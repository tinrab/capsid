use std::sync::Arc;

use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::StatusCode,
};
use capsid_error::{Error, Result};
use capsid_model::{
    Validate as _,
    script::{
        Claimed, CronClaim, EventClaim, EventLease, HostView, LoadedVersion, MeterReport,
        Validation,
    },
};
use capsid_protocol::ContentDigest;

use crate::{
    GuestOperation, GuestReply, ScriptOperation,
    gateway::{
        Context, MAX_COMMAND_BYTES, ask,
        request::{Reply, json_body},
    },
};

pub(crate) async fn list(State(context): State<Arc<Context>>) -> Reply<HostView> {
    Ok(Json(script(&context, ScriptOperation::List).await?))
}

pub(crate) async fn load(
    State(context): State<Arc<Context>>,
    Path(version): Path<ContentDigest>,
) -> Reply<LoadedVersion> {
    Ok(Json(
        script(&context, ScriptOperation::Load { version }).await?,
    ))
}

pub(crate) async fn validated(
    State(context): State<Arc<Context>>,
    Path(version): Path<ContentDigest>,
    body: Body,
) -> Result<StatusCode> {
    let validation: Validation =
        json_body(body, MAX_COMMAND_BYTES, "invalid script validation").await?;
    let operation = ScriptOperation::Validated {
        version,
        validation,
    };
    script::<()>(&context, operation).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn claim_cron(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Reply<Claimed> {
    let claim: CronClaim = json_body(body, MAX_COMMAND_BYTES, "invalid cron claim").await?;
    let operation = ScriptOperation::Claim {
        script: name,
        claim,
    };
    Ok(Json(script(&context, operation).await?))
}

pub(crate) async fn claim_events(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Reply<EventLease> {
    let claim: EventClaim = json_body(body, MAX_COMMAND_BYTES, "invalid event claim").await?;
    let operation = ScriptOperation::Events {
        script: name,
        claim,
    };
    Ok(Json(script(&context, operation).await?))
}

pub(crate) async fn report_meters(
    State(context): State<Arc<Context>>,
    body: Body,
) -> Result<StatusCode> {
    let report: MeterReport =
        json_body(body, MAX_COMMAND_BYTES, "invalid script meter report").await?;
    report.validate()?;
    script::<()>(&context, ScriptOperation::Meters { report }).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn script<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    operation: ScriptOperation,
) -> Result<T> {
    ask(context, GuestOperation::Script(operation)).await
}
