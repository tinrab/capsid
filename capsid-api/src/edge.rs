use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    Name,
    access::ObjectKind,
    api::route,
    certificate::{AcmeAccount, AcmeSpec, Certificate},
    edge::{ApiKey, CreateKey, CreatedKey, Entrance, PutRoute, Route},
};

use crate::{
    ApiState,
    access::{CLUSTER_WIDE, Routes, collection},
    control::edge as control,
};

// Where clients reach the routes, as an online edge reports it; without one,
// the routes have no address yet.
async fn entrance(state: &ApiState) -> Option<Entrance> {
    let nodes = state.cluster.nodes().await.ok()?;
    nodes
        .iter()
        .filter(|node| node.serves(&[]))
        .filter_map(|node| node.report.as_ref()?.edge)
        .max_by_key(|entrance| entrance.secure)
}

fn locate(route: &mut Route, entrance: Option<Entrance>) {
    route.url = entrance.map(|entrance| entrance.url(&route.host, &route.spec.path));
}

async fn located(state: &ApiState, mut route: Route) -> Route {
    locate(&mut route, entrance(state).await);
    route
}

async fn put(
    state: ApiState,
    Path(name): Path<Name>,
    Json(request): Json<PutRoute>,
) -> Result<Json<Route>> {
    let spec = request.spec;
    let caller = state.caller()?.clone();
    let put = state.call(control::Put { caller, name, spec }).await?;
    Ok(Json(located(&state, put).await))
}

async fn list(state: ApiState) -> Result<Json<Vec<Route>>> {
    let mut routes = state.call(control::List).await?;
    let entrance = entrance(&state).await;
    for route in &mut routes {
        locate(route, entrance);
    }
    Ok(Json(routes))
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Route>> {
    let found = state.call(control::Get { target }).await?;
    Ok(Json(located(&state, found).await))
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Route>> {
    state.reply(control::Remove { target }).await
}

async fn list_keys(state: ApiState) -> Result<Json<Vec<ApiKey>>> {
    state.reply(control::ListKeys).await
}

async fn create_key(state: ApiState, Json(request): Json<CreateKey>) -> Result<Json<CreatedKey>> {
    state.reply(control::CreateKey { request }).await
}

async fn remove_key(state: ApiState, Path(target): Path<String>) -> Result<Json<ApiKey>> {
    state.reply(control::RemoveKey { target }).await
}

async fn set_acme(state: ApiState, Json(spec): Json<AcmeSpec>) -> Result<Json<AcmeAccount>> {
    state.reply(control::SetAcme { spec }).await
}

async fn show_acme(state: ApiState) -> Result<Json<AcmeAccount>> {
    state.reply(control::ShowAcme).await
}

async fn remove_acme(state: ApiState) -> Result<Json<AcmeAccount>> {
    state.reply(control::RemoveAcme).await
}

async fn certificates(state: ApiState) -> Result<Json<Vec<Certificate>>> {
    state.reply(control::Certificates).await
}

async fn certificate(state: ApiState, Path(host): Path<String>) -> Result<Json<Certificate>> {
    state.reply(control::ShowCertificate { host }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::CERTIFICATES, CLUSTER_WIDE, get(certificates))
        .route(
            route::ACME_ACCOUNT,
            CLUSTER_WIDE,
            get(show_acme).post(set_acme),
        )
        .route(route::ACME_ACCOUNT_REMOVE, CLUSTER_WIDE, post(remove_acme))
        .route(route::CERTIFICATE, CLUSTER_WIDE, get(certificate))
        .route(route::ROUTES, collection(ObjectKind::Route), get(list))
        .route(
            route::EDGE_ROUTE,
            collection(ObjectKind::Route),
            get(inspect).post(put),
        )
        .route(
            route::EDGE_ROUTE_REMOVE,
            collection(ObjectKind::Route),
            post(remove),
        )
        .route(
            route::API_KEYS,
            collection(ObjectKind::ApiKey),
            get(list_keys).post(create_key),
        )
        .route(
            route::API_KEY_REMOVE,
            collection(ObjectKind::ApiKey),
            post(remove_key),
        )
}
