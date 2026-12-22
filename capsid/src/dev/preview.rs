use std::num::NonZeroU16;

use capsid_client::Client;
use capsid_core::{Category, ErrorReport};
use capsid_error::{Error, Result};
use capsid_model::{
    Name, Validate as _,
    api::route,
    dev::BOX,
    edge::{Access, Limits, PutRouteRequest, Route, RouteSpec, Target},
};

use crate::output::Output;

fn name(port: NonZeroU16) -> Result<Name> {
    Ok(format!("{BOX}-{port}").parse()?)
}

// The port of the box that a preview of `dev` leads to; None for a route that
// someone made themselves.
fn port(route: &Route) -> Result<Option<NonZeroU16>> {
    match &route.spec.target {
        Target::Service { service, port }
            if service.as_str() == BOX && route.name == name(*port)? =>
        {
            Ok(Some(*port))
        }
        _ => Ok(None),
    }
}

// Gives each of `ports` of the box a route for people and removes those of
// other ports. Returns the URLs, which need an edge. `verb` is the command that
// does it, for its progress.
pub(crate) async fn put(
    client: &Client,
    verb: &str,
    ports: &[NonZeroU16],
    output: Output,
) -> Result<Vec<String>> {
    remove_except(client, ports).await?;
    let mut urls = Vec::new();
    for port in ports {
        let spec = RouteSpec {
            host: None,
            path: "/".to_owned(),
            target: Target::Service {
                service: BOX.parse()?,
                port: *port,
            },
            access: Access::People,
            sticky_header: None,
            limits: Limits::default(),
        };
        spec.validate()?;
        let put = client
            .post::<_, Route>(&route::edge_route(&name(*port)?), &PutRouteRequest { spec })
            .await;
        match put {
            Ok(route) => urls.extend(route.url),
            // The box works without them, so a project that may have no
            // routes still gets its instance.
            Err(error)
                if matches!(
                    error.category(),
                    Category::PermissionDenied | Category::InvalidInput | Category::QuotaExceeded
                ) =>
            {
                output.progress(format_args!(
                    "{verb}: the box has no URLs: {}",
                    error.report()
                ));
                return Ok(Vec::new());
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(urls)
}

pub(crate) async fn remove_except(client: &Client, kept: &[NonZeroU16]) -> Result<()> {
    let routes: Vec<Route> = client.get(route::ROUTES).await?;
    for route in &routes {
        if port(route)?.is_some_and(|port| !kept.contains(&port)) {
            let _: Route = client
                .post_empty(&route::edge_route_remove(&route.name))
                .await?;
        }
    }
    Ok(())
}

// Where the instance's edge serves `port` of its box.
pub(crate) async fn url(client: &Client, port: NonZeroU16) -> Result<String> {
    let found = client
        .get::<Route>(&route::edge_route(&name(port)?))
        .await
        .map_err(|error| {
            if error.is_not_found() {
                Error::not_found(format!(
                    "the box has no URL for port {port}; list it in [dev] forward and run `capsid dev up`"
                ))
            } else {
                error.into()
            }
        })?;
    found
        .url
        .ok_or_else(|| Error::precondition_failed("no edge runs, so the box has no URL"))
}
