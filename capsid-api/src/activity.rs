use std::{cell::Cell, sync::Arc};

use axum::{
    Json,
    extract::{MatchedPath, Query, Request},
    http::Method,
    middleware::Next,
    response::Response,
    routing::get,
};
use capsid_core::{Category, ErrorReport, diagnostic};
use capsid_error::Result;
use capsid_model::{
    RequestId,
    access::{Action, ObjectKind, Verb},
    activity::{self, Entry},
    api::route,
    time::UnixMillis,
};

use crate::{
    ApiState,
    access::{Access, Routes, Rule},
    control::activity as control,
    tokens::Caller,
};

tokio::task_local! {
    // The ID of the control request a handler sent, which the entry for its
    // HTTP request names; the middleware never reads the body that holds it.
    static REQUEST_ID: Cell<Option<RequestId>>;
}

pub(crate) fn note_request(id: RequestId) {
    let _ = REQUEST_ID.try_with(|noted| noted.set(Some(id)));
}

async fn list(state: ApiState, Query(query): Query<activity::Query>) -> Result<Json<Vec<Entry>>> {
    let caller = state.caller()?.clone();
    state.reply(control::List { caller, query }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new().route(route::ACTIVITY, Access::Authenticated, get(list))
}

// Reads, uses of KMS keys, which would flood the log, and the daemon's
// internal routes are not recorded.
fn recorded(method: &Method, rule: Option<Rule>) -> bool {
    method != Method::GET
        && method != Method::HEAD
        && match rule {
            Some(Rule::Authenticated) => true,
            Some(Rule::Act(check)) => check.action != Action::new(ObjectKind::Kms, Verb::Act),
            _ => false,
        }
}

struct Answered {
    route: String,

    path: String,

    request_id: Option<RequestId>,

    status: u16,
}

fn entry(caller: &Caller, method: &Method, answered: Answered) -> Entry {
    let Answered {
        route,
        path,
        request_id,
        status,
    } = answered;
    Entry {
        sequence: 0,
        at: UnixMillis::now(),
        principal: caller.principal.clone(),
        project: caller.acting(),
        project_name: None,
        method: method.to_string(),
        route,
        path,
        request_id,
        status,
        category: (status >= 400).then(|| Category::from_status(status)),
        peer: None,
    }
}

// Records a mutating request once it is answered. Recording goes through the
// control queue without waiting, so it never delays or fails the request.
pub(crate) async fn record(state: ApiState, request: Request, next: Next) -> Response {
    observe(request, next, |entry| {
        if let Err(error) = state.controller.send(control::Record { entry }) {
            diagnostic::warning!("API activity was not recorded: {}", error.report());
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
    let rule = request.extensions().get::<Rule>().copied();
    let path = request.uri().path().to_owned();
    let (response, request_id) = REQUEST_ID
        .scope(Cell::new(None), async {
            let response = next.run(request).await;
            (response, REQUEST_ID.with(Cell::get))
        })
        .await;
    let (Some(route), Some(caller)) = (pattern, caller) else {
        return response;
    };
    if !recorded(&method, rule) {
        return response;
    }

    let status = response.status().as_u16();
    sink(entry(
        &caller,
        &method,
        Answered {
            route,
            path,
            request_id,
            status,
        },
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
    use capsid_core::{Category, sync, testing::Result};
    use capsid_model::{activity::Entry, api::route};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::{Answered, entry, note_request, observe, recorded};
    use crate::{
        access::{Rule, Rules},
        server, testing,
    };

    fn routes() -> Rules {
        server::routes().into_parts().1
    }

    #[tokio::test]
    async fn test_an_entry_keeps_no_part_of_the_request_body_or_query() -> Result {
        let entries = Arc::new(Mutex::new(Vec::<Entry>::new()));
        let request_id = capsid_model::RequestId::new();
        let recorded = Arc::clone(&entries);
        let app = Router::new()
            .route(
                route::VOLUMES,
                post(move |Json(body): Json<serde_json::Value>| async move {
                    note_request(request_id);
                    Json(body)
                }),
            )
            .route_layer(middleware::from_fn(move |request: Request, next: Next| {
                let recorded = Arc::clone(&recorded);
                observe(request, next, move |entry| {
                    sync::lock(&recorded).push(entry);
                })
            }))
            .route_layer(middleware::from_fn(
                |mut request: Request, next: Next| async move {
                    request.extensions_mut().insert(Arc::new(testing::root()));
                    request.extensions_mut().insert(Rule::Authenticated);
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
                    "POST {}?token=query-secret-value HTTP/1.1\r\nhost: capsid\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    route::VOLUMES,
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await?;
        assert!(reply.contains("body-secret-value"), "{reply}");

        let stored = serde_json::to_string(&*sync::lock(&entries))?;
        assert_eq!(sync::lock(&entries).len(), 1);
        assert_eq!(sync::lock(&entries)[0].request_id, Some(request_id));
        assert!(stored.contains(route::VOLUMES), "{stored}");
        assert!(!stored.contains("secret-value"), "{stored}");
        Ok(())
    }

    #[test]
    fn test_only_mutating_requests_outside_internal_routes_are_recorded() {
        let rules = routes();
        let recorded = |method: Method, pattern| recorded(&method, rules.rule(&method, pattern));
        assert!(recorded(Method::POST, route::VOLUMES));
        assert!(recorded(Method::POST, route::PROJECTS));
        assert!(!recorded(Method::GET, route::VOLUMES));
        assert!(!recorded(Method::POST, route::CLUSTER_RECOVER));
        assert!(!recorded(Method::POST, route::KMS_KEY_USE));
        assert!(recorded(Method::POST, route::AUTHORITY_ISSUE));
        assert!(!recorded(Method::POST, "/v1/unlisted"));
    }

    #[test]
    fn test_a_failed_request_is_recorded_with_its_status_and_category() {
        let caller = testing::root();
        let path = "/v1/volumes/missing/remove".to_owned();
        let answered = |route: &str, status| Answered {
            route: route.to_owned(),
            path: path.clone(),
            request_id: None,
            status,
        };
        let failed = entry(&caller, &Method::POST, answered(route::VOLUME_REMOVE, 404));
        assert_eq!(failed.status, 404);
        assert_eq!(failed.category, Some(Category::NotFound));
        assert_eq!(failed.path, path);
        assert_eq!(failed.project, caller.acting());
        let denied = entry(&caller, &Method::POST, answered(route::VOLUMES, 403));
        assert_eq!(denied.category, Some(Category::PermissionDenied));
        let done = entry(&caller, &Method::POST, answered(route::VOLUMES, 200));
        assert_eq!(done.category, None);
    }
}
