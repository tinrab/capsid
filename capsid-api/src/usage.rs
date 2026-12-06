use axum::{Json, Router, extract::Query, routing::get};
use capsid_error::Result;
use capsid_model::{
    api::route,
    usage::{self, Export, ExportQuery, Total},
};

use crate::{ApiState, control::usage as control};

async fn totals(state: ApiState, Query(query): Query<usage::Query>) -> Result<Json<Vec<Total>>> {
    let project = state.caller()?.scope();
    state
        .call(control::Totals { project, query })
        .await
        .map(Json)
}

async fn export(state: ApiState, Query(query): Query<ExportQuery>) -> Result<Json<Export>> {
    state
        .call(control::Exported { after: query.after })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::USAGE, get(totals))
        .route(route::USAGE_EXPORT, get(export))
}
