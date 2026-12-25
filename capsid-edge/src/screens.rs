use std::{sync::Arc, time::Duration};

use capsid_host::{Result, net::Framed};
use capsid_model::{Name, edge::TableRoute};
use capsid_screen::Socket;
use hyper::{Method, Request, Response, body::Incoming};
use tokio::{io, time::Instant};

use crate::{
    admission::{Admission, Admitted},
    body::ResponseBody,
    durable::below,
    meter::Meter,
    refusal::Refusal,
    request::Context,
    upstream::Upstream,
};

// For a sandbox to wake, and for its VNC server to answer.
const SCREEN_TIMEOUT: Duration = Duration::from_mins(1);

// The page of one sandbox's screen, or the WebSocket which that page opens at
// the same address.
pub(crate) fn answer(
    context: &Context,
    route: &TableRoute,
    path: &str,
    mut request: Request<Incoming>,
) -> Result<Response<ResponseBody>, Refusal> {
    let name: Name = below(&route.path, path)
        .and_then(|name| name.parse().ok())
        .ok_or(Refusal::NoRoute)?;
    if request.method() != Method::GET {
        return Err(Refusal::Invalid);
    }

    let meter = Meter::start(&context.upstream, route.id);
    if !capsid_screen::asks_for_socket(&request) {
        return capsid_screen::page(name.as_str()).map_err(Refusal::failed);
    }

    let (response, socket) = capsid_screen::switch(&mut request).map_err(Refusal::invalid)?;
    let admission = context.admission.clone();
    let upstream = Arc::clone(&context.upstream);
    let route = route.clone();
    tokio::spawn(async move {
        // The browser may leave at any time.
        let _ = show(&admission, upstream.as_ref(), &route, &name, socket, meter).await;
    });
    Ok(response)
}

async fn show(
    admission: &Admission,
    upstream: &dyn Upstream,
    route: &TableRoute,
    name: &Name,
    socket: Socket,
    meter: Meter,
) -> Result<()> {
    let deadline = Instant::now() + SCREEN_TIMEOUT;
    let entered = admission
        .enter(upstream, route, Some(name), None, Some(deadline))
        .await;
    match entered {
        Ok(Admitted {
            stream,
            lease: _lease,
        }) => {
            let (reader, writer) = io::split(stream);
            let screen = meter.watch(Framed::new(reader, writer));
            capsid_screen::bridge(socket, screen).await
        }
        Err(refusal) => {
            let reason = match refusal {
                Refusal::Unavailable => "No sandbox with this name and a screen runs.",
                Refusal::Busy => "Too many others wait for a screen. Try again later.",
                _ => {
                    "The sandbox has no screen: no VNC server answers on its port 5900, or it still starts."
                }
            };
            capsid_screen::refuse(socket, reason).await
        }
    }
}
