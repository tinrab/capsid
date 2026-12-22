use std::sync::Arc;

use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::HeaderMap,
    response::Response,
};
use capsid_error::{Error, Result};
use capsid_model::ledger::{Access, Binding, Writer};
use serde::Serialize;

use crate::{
    GuestOperation,
    gateway::{
        Context, ask,
        request::{Parameters, parameters, request_id},
    },
    ledgers::{
        AppendQuery, ClaimQuery, EpochQuery, Ledger, ReadQuery, TailQuery, TrimQuery,
        snapshot_index, snapshot_objects,
    },
};

#[derive(Serialize)]
pub(crate) struct LedgerBinding {
    name: String,

    access: Access,
}

pub(crate) async fn list(State(context): State<Arc<Context>>) -> Json<Vec<LedgerBinding>> {
    Json(bindings(&context))
}

// The ledger a sandbox binds as `name`, or the script a script host's
// request acts for, if the binding gives `access`.
async fn ledger(context: &Context, name: &str, access: Access) -> Result<Ledger> {
    let binding = match context.script.get() {
        Some(_) => {
            let operation = GuestOperation::ScriptLedger {
                name: name.to_owned(),
            };
            ask::<Binding>(context, operation).await?
        }
        None => binding(context, name)?.clone(),
    };
    if access == Access::Append && binding.access != Access::Append {
        return Err(Error::denied("the ledger is bound read-only"));
    }

    let instance = &context.attempt.instance;
    Ok(Ledger {
        calls: Arc::clone(&context.gateway.ledgers),
        ledger: binding
            .ledger
            .ok_or_else(|| Error::internal("ledger binding was not pinned"))?,
        writer: Writer::Attempt {
            instance: instance.id,
            attempt: instance.attempt,
        },
    })
}

pub(crate) async fn append(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<AppendQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    let request = request_id(&headers)?;
    Ok(ledger
        .append(request, parameters(query)?, &headers, body)
        .await)
}

pub(crate) async fn read(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ReadQuery>,
) -> Result<Response> {
    Ok(ledger(&context, &name, Access::Read)
        .await?
        .read(parameters(query)?)
        .await)
}

pub(crate) async fn tail(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<TailQuery>,
) -> Result<Response> {
    Ok(ledger(&context, &name, Access::Read)
        .await?
        .tail(parameters(query)?)
        .await)
}

pub(crate) async fn claim(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ClaimQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    Ok(ledger
        .claim(request_id(&headers)?, parameters(query)?)
        .await)
}

pub(crate) async fn release(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<EpochQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    Ok(ledger
        .release(request_id(&headers)?, parameters(query)?)
        .await)
}

pub(crate) async fn trim(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<TrimQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    Ok(ledger.trim(request_id(&headers)?, parameters(query)?).await)
}

pub(crate) async fn put_snapshot(
    State(context): State<Arc<Context>>,
    Path((name, index)): Path<(String, u64)>,
    query: Parameters<EpochQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    let (body, objects) = snapshot_objects(&headers, body).await?;
    let kept = objects.is_some();
    if let Some(objects) = objects {
        let operation = GuestOperation::KeepSnapshotObjects {
            ledger: ledger.ledger,
            index,
            objects,
        };
        ask::<()>(&context, operation).await?;
    }

    Ok(ledger
        .put_snapshot(request_id(&headers)?, index, parameters(query)?, kept, body)
        .await)
}

pub(crate) async fn snapshots(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
) -> Result<Response> {
    Ok(ledger(&context, &name, Access::Read)
        .await?
        .snapshots()
        .await)
}

pub(crate) async fn get_snapshot(
    State(context): State<Arc<Context>>,
    Path((name, index)): Path<(String, String)>,
) -> Result<Response> {
    let index = snapshot_index(&index)?;
    Ok(ledger(&context, &name, Access::Read)
        .await?
        .get_snapshot(index)
        .await)
}

pub(crate) fn bindings(context: &Context) -> Vec<LedgerBinding> {
    context
        .attempt
        .instance
        .spec
        .ledgers
        .iter()
        .map(|binding| LedgerBinding {
            name: binding.name.as_str().to_owned(),
            access: binding.access,
        })
        .collect()
}

fn binding<'a>(context: &'a Context, name: &str) -> Result<&'a Binding> {
    context
        .attempt
        .instance
        .spec
        .ledgers
        .iter()
        .find(|binding| binding.name == name)
        .ok_or_else(|| Error::not_found("this sandbox binds no such ledger"))
}
