use axum::{Json, extract::Query, routing::get};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::route,
    price::{Level, ListQuery, SetRequest},
    usage::{self, Export, ExportQuery, Total},
};

use crate::{
    ApiState,
    access::{Access, Routes, collection},
    control::usage as control,
};

async fn totals(state: ApiState, Query(query): Query<usage::Query>) -> Result<Json<Vec<Total>>> {
    state.reply(control::Totals { query }).await
}

async fn export(state: ApiState, Query(query): Query<ExportQuery>) -> Result<Json<Export>> {
    state.reply(control::Exported { after: query.after }).await
}

async fn prices(state: ApiState, Query(query): Query<ListQuery>) -> Result<Json<Vec<Level>>> {
    let caller = state.caller()?.clone();
    state
        .reply(control::Prices {
            caller,
            project: query.project,
        })
        .await
}

async fn set_prices(state: ApiState, Json(request): Json<SetRequest>) -> Result<Json<Level>> {
    let caller = state.caller()?.clone();
    state.reply(control::SetPrices { caller, request }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::USAGE, collection(ObjectKind::Usage), get(totals))
        .route(
            route::USAGE_EXPORT,
            collection(ObjectKind::Usage),
            get(export),
        )
        .route(
            route::PRICES,
            Access::Authenticated,
            get(prices).post(set_prices),
        )
}
