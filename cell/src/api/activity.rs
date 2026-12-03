use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{MatchedPath, Query, Request},
    http::Method,
    middleware::Next,
    response::Response,
    routing::get,
};
use cell_model::{
    Category,
    access::Permission,
    activity::{self, Entry},
    api::route,
    time::UnixMillis,
};

use super::{ApiState, access, control::activity as control};
use crate::{access::Caller, error::Result};

async fn list(
    state: ApiState,
    Query(query): Query<activity::Query>,
) -> Result<Json<Vec<Entry>>> {
    let caller = state.caller()?.clone();
    state.call(control::List { caller, query }).await.map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new().route(route::ACTIVITY, get(list))
}

// Reads and the daemon's internal routes are not recorded.
fn recorded(method: &Method, pattern: &str) -> bool {
    method != Method::GET
        && method != Method::HEAD
        && matches!(
            access::required(method, pattern),
            Ok(Some(permission)) if permission != Permission::Internal
        )
}

// Records a mutating request once it is answered. Recording goes through the
// control queue without waiting, so it never delays or fails the request.
pub(crate) async fn record(state: ApiState, request: Request, next: Next) -> Response {
    let method = request.method().clone();
    let pattern = request
        .extensions()
        .get::<MatchedPath>()
        .map(|path| path.as_str().to_owned());
    let caller = request.extensions().get::<Arc<Caller>>().cloned();
    let path = request.uri().path().to_owned();
    let response = next.run(request).await;
    let (Some(route), Some(caller)) = (pattern, caller) else {
        return response;
    };
    if !recorded(&method, &route) {
        return response;
    }

    let status = response.status().as_u16();
    let entry = Entry {
        sequence: 0,
        at: UnixMillis::now(),
        principal: caller.principal.clone(),
        project: caller.scope(),
        project_name: None,
        method: method.to_string(),
        route,
        path,
        status,
        category: (status >= 400).then(|| Category::from_status(status)),
    };
    if let Err(error) = state.controller.send(control::Record { entry }) {
        cell_host::diagnostic_warning!("API activity was not recorded: {error}");
    }
    response
}

#[cfg(test)]
mod tests {
    use axum::http::Method;
    use cell_model::api::route;

    use super::recorded;

    #[test]
    fn test_only_mutating_requests_outside_internal_routes_are_recorded() {
        assert!(recorded(&Method::POST, route::VOLUMES));
        assert!(recorded(&Method::POST, route::PROJECTS));
        assert!(!recorded(&Method::GET, route::VOLUMES));
        assert!(!recorded(&Method::POST, route::GUEST));
        assert!(!recorded(&Method::POST, "/v1/unlisted"));
    }
}
