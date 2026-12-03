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

async fn list(state: ApiState, Query(query): Query<activity::Query>) -> Result<Json<Vec<Entry>>> {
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

fn entry(caller: &Caller, method: &Method, route: String, path: String, status: u16) -> Entry {
    Entry {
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
    }
}

// Records a mutating request once it is answered. Recording goes through the
// control queue without waiting, so it never delays or fails the request.
pub(crate) async fn record(state: ApiState, request: Request, next: Next) -> Response {
    observe(request, next, |entry| {
        if let Err(error) = state.controller.send(control::Record { entry }) {
            cell_host::diagnostic_warning!("API activity was not recorded: {error}");
        }
    })
    .await
}

// Builds the entry from the request line, the matched route, the caller, and
// the status; it never reads the body or the query, which can carry secrets.
async fn observe(request: Request, next: Next, sink: impl FnOnce(Entry)) -> Response {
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

    sink(entry(
        &caller,
        &method,
        route,
        path,
        response.status().as_u16(),
    ));
    response
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{
        Json, Router,
        extract::Request,
        http::Method,
        middleware::{self, Next},
        routing::post,
    };
    use cell_model::{Category, activity::Entry, api::route};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::{entry, observe, recorded};
    use crate::{access::Caller, testing::Result};

    #[tokio::test]
    async fn test_an_entry_keeps_no_part_of_the_request_body_or_query() -> Result {
        let entries = Arc::new(Mutex::new(Vec::<Entry>::new()));
        let recorded = Arc::clone(&entries);
        let app = Router::new()
            .route(
                route::VOLUMES,
                post(|Json(body): Json<serde_json::Value>| async move { Json(body) }),
            )
            .route_layer(middleware::from_fn(move |request: Request, next: Next| {
                let recorded = Arc::clone(&recorded);
                observe(request, next, move |entry| {
                    cell_host::lock(&recorded).push(entry);
                })
            }))
            .route_layer(middleware::from_fn(
                |mut request: Request, next: Next| async move {
                    request.extensions_mut().insert(Arc::new(Caller::root()));
                    next.run(request).await
                },
            ));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        tokio::spawn(async move { axum::serve(listener, app).await });

        let body = r#"{"secret":"body-secret-value"}"#;
        let mut stream = TcpStream::connect(address).await?;
        stream
            .write_all(
                format!(
                    "POST {}?token=query-secret-value HTTP/1.1\r\nhost: cell\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    route::VOLUMES,
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await?;
        assert!(reply.contains("body-secret-value"), "{reply}");

        let stored = serde_json::to_string(&*cell_host::lock(&entries))?;
        assert_eq!(cell_host::lock(&entries).len(), 1);
        assert!(stored.contains(route::VOLUMES), "{stored}");
        assert!(!stored.contains("secret-value"), "{stored}");
        Ok(())
    }

    #[test]
    fn test_only_mutating_requests_outside_internal_routes_are_recorded() {
        assert!(recorded(&Method::POST, route::VOLUMES));
        assert!(recorded(&Method::POST, route::PROJECTS));
        assert!(!recorded(&Method::GET, route::VOLUMES));
        assert!(!recorded(&Method::POST, route::GUEST));
        assert!(!recorded(&Method::POST, "/v1/unlisted"));
    }

    #[test]
    fn test_a_failed_request_is_recorded_with_its_status_and_category() {
        let caller = Caller::root();
        let path = "/v1/volumes/missing/remove".to_owned();
        let failed = entry(
            &caller,
            &Method::POST,
            route::VOLUME_REMOVE.to_owned(),
            path.clone(),
            404,
        );
        assert_eq!(failed.status, 404);
        assert_eq!(failed.category, Some(Category::NotFound));
        assert_eq!(failed.path, path);
        assert_eq!(failed.project, caller.scope());
        let denied = entry(
            &caller,
            &Method::POST,
            route::VOLUMES.to_owned(),
            path.clone(),
            403,
        );
        assert_eq!(denied.category, Some(Category::PermissionDenied));
        let done = entry(&caller, &Method::POST, route::VOLUMES.to_owned(), path, 200);
        assert_eq!(done.category, None);
    }
}
