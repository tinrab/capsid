use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::{Error, Result};
use capsid_model::{
    LinkId, Name, Valid,
    access::ObjectKind,
    api::route,
    certificate::{AcmeAccount, AcmeSpec, Certificate},
    edge::{
        ApiKey, CreateKeyRequest, CreatedKey, Entrance, PutRouteRequest, Route,
        links::{CreateLink, LINK_PARAMETER, Link, LinkKind, LiveLink},
        passes::{Address, ENTER_PATH, OpenRoute, Opened, TICKET_PARAMETER},
    },
};

use crate::{
    ApiState,
    access::{Access, CLUSTER_WIDE, Routes, collection, record},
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
    Json(request): Json<PutRouteRequest>,
) -> Result<Json<Route>> {
    let caller = state.caller()?.clone();
    let put = control::Put {
        caller,
        name,
        request,
    };
    let put = state.call(put).await?;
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

async fn inspect(state: ApiState, Path(name): Path<String>) -> Result<Json<Route>> {
    let found = state.call(control::Get { name }).await?;
    Ok(Json(located(&state, found).await))
}

async fn remove(state: ApiState, Path(name): Path<String>) -> Result<Json<Route>> {
    state.reply(control::Remove { name }).await
}

// The link leads to the edge that the cluster reports, never to the port that
// the caller's URL names, which someone else may listen on.
async fn open(state: ApiState, Json(request): Json<OpenRoute>) -> Result<Json<Opened>> {
    let address: Address = request.url.parse()?;
    let entrance = entrance(&state)
        .await
        .ok_or_else(|| Error::conflict("no edge runs, so the route has no address yet"))?;
    let enter = entrance.url(&address.host, ENTER_PATH);
    let caller = state.caller()?.clone();
    let control::Ticket { secret, expires_at } =
        state.call(control::Open { caller, address }).await?;
    Ok(Json(Opened {
        url: format!("{enter}?{TICKET_PARAMETER}={secret}"),
        expires_at,
    }))
}

async fn create_link(
    state: ApiState,
    Path(target): Path<String>,
    Json(create): Json<CreateLink>,
) -> Result<Json<Link>> {
    let entrance = entrance(&state)
        .await
        .ok_or_else(|| Error::conflict("no edge runs, so a link would lead nowhere"))?;
    let kind = create.kind;
    let caller = state.caller()?.clone();
    let made = state
        .call(control::CreateLink {
            caller,
            target,
            create: Valid::create(create)?,
        })
        .await?;
    let mut url = entrance.url(&made.host, &made.path);
    if kind == LinkKind::Devtools {
        // `ws` or `wss`, as clients of the protocol take it.
        url = url.replacen("http", "ws", 1);
    }
    Ok(Json(Link {
        id: made.id,
        url: format!("{url}?{LINK_PARAMETER}={}", made.signed),
        expires_at: made.expires_at,
    }))
}

async fn list_links(state: ApiState, Path(target): Path<String>) -> Result<Json<Vec<LiveLink>>> {
    state.reply(control::ListLinks { target }).await
}

async fn remove_link(
    state: ApiState,
    Path((target, id)): Path<(String, LinkId)>,
) -> Result<Json<LiveLink>> {
    state.reply(control::RemoveLink { target, id }).await
}

async fn list_keys(state: ApiState) -> Result<Json<Vec<ApiKey>>> {
    state.reply(control::ListKeys).await
}

async fn create_key(
    state: ApiState,
    Json(request): Json<CreateKeyRequest>,
) -> Result<Json<CreatedKey>> {
    state.reply(control::CreateKey { request }).await
}

async fn remove_key(state: ApiState, Path(name): Path<String>) -> Result<Json<ApiKey>> {
    state.reply(control::RemoveKey { name }).await
}

async fn put_acme(state: ApiState, Json(spec): Json<AcmeSpec>) -> Result<Json<AcmeAccount>> {
    state.reply(control::PutAcme { spec }).await
}

async fn inspect_acme(state: ApiState) -> Result<Json<AcmeAccount>> {
    state.reply(control::GetAcme).await
}

async fn remove_acme(state: ApiState) -> Result<Json<AcmeAccount>> {
    state.reply(control::RemoveAcme).await
}

async fn list_certificates(state: ApiState) -> Result<Json<Vec<Certificate>>> {
    state.reply(control::ListCertificates).await
}

async fn inspect_certificate(
    state: ApiState,
    Path(host): Path<String>,
) -> Result<Json<Certificate>> {
    state.reply(control::GetCertificate { host }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::CERTIFICATES, CLUSTER_WIDE, get(list_certificates))
        .route(
            route::ACME_ACCOUNT,
            CLUSTER_WIDE,
            get(inspect_acme).post(put_acme),
        )
        .route(route::ACME_ACCOUNT_REMOVE, CLUSTER_WIDE, post(remove_acme))
        .route(route::CERTIFICATE, CLUSTER_WIDE, get(inspect_certificate))
        .route(route::ROUTES, collection(ObjectKind::Route), get(list))
        .route(
            route::EDGE_ROUTE,
            record(ObjectKind::Route),
            get(inspect).post(put),
        )
        .route(
            route::EDGE_ROUTE_REMOVE,
            record(ObjectKind::Route),
            post(remove),
        )
        .route(route::ROUTE_PASSES, Access::Authenticated, post(open))
        .route(
            route::INSTANCE_LINKS,
            record(ObjectKind::Instance).exec(),
            get(list_links).post(create_link),
        )
        .route(
            route::INSTANCE_LINK_REMOVE,
            record(ObjectKind::Instance).exec(),
            post(remove_link),
        )
        .route(
            route::API_KEYS,
            collection(ObjectKind::ApiKey),
            get(list_keys).post(create_key),
        )
        .route(
            route::API_KEY_REMOVE,
            record(ObjectKind::ApiKey),
            post(remove_key),
        )
}
