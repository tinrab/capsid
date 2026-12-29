use std::{num::NonZeroU16, sync::Arc, time::Duration};

use capsid_host::{
    Result,
    net::{Framed, hop},
};
use capsid_model::{
    DEVTOOLS_RELAY_PORT, InstanceId, Name, SCREEN_PORT,
    edge::{Destination, Shown, TableRoute, links::DEVTOOLS_SEGMENT},
};
use capsid_screen::{Input, Socket};
use hyper::{
    Method, Request, Response, Uri, Version,
    body::Incoming,
    header::{self, HeaderValue},
};
use tokio::{io, time::Instant};

use crate::{
    admission::{Admission, Admitted},
    body::{ResponseBody, Upload},
    clock::Clock,
    links::Grant,
    meter::Meter,
    refusal::Refusal,
    request::{Context, Replica, below},
    upstream::Upstream,
};

// For a sandbox to wake, and for its VNC server to answer.
const SCREEN_TIMEOUT: Duration = Duration::from_mins(1);

// The port of a sandbox that a request below a route to screens is for.
#[derive(Clone)]
pub(crate) struct Screen {
    name: Name,

    port: NonZeroU16,

    // The one a link opens. Another sandbox may take the name later.
    instance: Option<InstanceId>,
}

impl Screen {
    pub(crate) fn name(&self) -> &Name {
        &self.name
    }

    pub(crate) fn port(&self) -> NonZeroU16 {
        self.port
    }

    pub(crate) fn is(&self, shown: &Shown) -> bool {
        self.instance
            .is_none_or(|instance| instance == shown.instance)
    }
}

// The page of one sandbox's screen, the WebSocket which that page opens at the
// same address, or the WebSocket of its browser's DevTools.
pub(crate) async fn answer(
    context: &Context,
    route: &TableRoute,
    path: &str,
    mut request: Request<Incoming>,
    grant: Grant,
) -> Result<Response<ResponseBody>, Refusal> {
    let path = below(&route.path, path).ok_or(Refusal::NoRoute)?;
    let (name, rest) = path
        .split_once('/')
        .map_or((path, None), |(name, rest)| (name, Some(rest)));
    let port = match rest {
        None => SCREEN_PORT,
        Some(DEVTOOLS_SEGMENT) => DEVTOOLS_RELAY_PORT,
        Some(_) => return Err(Refusal::NoRoute),
    };
    let screen = Screen {
        name: name.parse().ok().ok_or(Refusal::NoRoute)?,
        port,
        instance: grant.instance(),
    };
    if let Destination::Screens { sandboxes } = &route.to
        && let Some(shown) = sandboxes.get(&screen.name)
        && !screen.is(shown)
    {
        return Err(Refusal::Link);
    }

    if request.method() != Method::GET {
        return Err(Refusal::Invalid);
    }

    if port == DEVTOOLS_RELAY_PORT {
        if !grant.opens_devtools() {
            return Err(Refusal::Link);
        }
        return debug(context, route, screen, request, grant).await;
    }

    if !grant.opens_page() {
        return Err(Refusal::Link);
    }

    let meter = Meter::start(&context.upstream, route.id);
    let input = if grant.only_views() {
        Input::Refused
    } else {
        Input::Allowed
    };
    if !capsid_screen::asks_for_socket(&request) {
        return capsid_screen::page(screen.name.as_str(), input, grant.embedders())
            .map_err(Refusal::failed);
    }

    let (response, socket) = capsid_screen::switch(&mut request).map_err(Refusal::invalid)?;
    let admission = context.admission.clone();
    let upstream = Arc::clone(&context.upstream);
    let route = route.clone();
    tokio::spawn(async move {
        let showing = Showing {
            socket,
            input,
            grant,
        };
        // The browser may leave at any time.
        let _ = showing
            .show(&admission, upstream.as_ref(), &route, &screen, meter)
            .await;
    });
    Ok(response)
}

struct Showing {
    socket: Socket,

    input: Input,

    grant: Grant,
}

impl Showing {
    async fn show(
        self,
        admission: &Admission,
        upstream: &dyn Upstream,
        route: &TableRoute,
        screen: &Screen,
        meter: Meter,
    ) -> Result<()> {
        let deadline = Instant::now() + SCREEN_TIMEOUT;
        let entered = admission
            .enter(upstream, route, Some(screen), None, Some(deadline))
            .await;
        match entered {
            Ok(Admitted {
                stream,
                lease: _lease,
            }) => {
                let (reader, writer) = io::split(stream);
                let screen = meter.watch(Framed::new(reader, writer));
                capsid_screen::bridge(self.socket, screen, self.input, self.grant.ended()).await
            }
            Err(refusal) => {
                let reason = match refusal {
                    Refusal::Unavailable => "No sandbox with this name and a screen runs.",
                    Refusal::Busy => "Too many others wait for a screen. Try again later.",
                    _ => {
                        "The sandbox has no screen: no VNC server answers on its port 5900, or it still starts."
                    }
                };
                capsid_screen::refuse(self.socket, reason).await
            }
        }
    }
}

// Passes a client of the DevTools protocol on to the relay in the browser's
// image, which has one address for it.
async fn debug(
    context: &Context,
    route: &TableRoute,
    screen: Screen,
    mut request: Request<Incoming>,
    grant: Grant,
) -> Result<Response<ResponseBody>, Refusal> {
    if !capsid_screen::asks_for_socket(&request) {
        return Err(Refusal::Socket);
    }

    let switch = hop::Switch::take(&mut request);
    let (mut parts, incoming) = request.into_parts();
    parts.uri = Uri::from_static("/");
    parts.version = Version::HTTP_11;
    hop::strip(&mut parts.headers).map_err(Refusal::invalid)?;
    // A browser with a link may have a pass too, which the sandbox must not see.
    for credential in [header::AUTHORIZATION, header::COOKIE] {
        parts.headers.remove(credential);
    }

    parts
        .headers
        .insert(header::HOST, HeaderValue::from_static("localhost"));

    let clock = Clock::start(SCREEN_TIMEOUT, None);
    let Admitted { stream, lease } = context
        .admission
        .enter(
            context.upstream.as_ref(),
            route,
            Some(&screen),
            None,
            Some(Instant::now() + SCREEN_TIMEOUT),
        )
        .await?;
    clock.touch();
    let meter = Meter::start(&context.upstream, route.id);
    let upload = Upload::new(incoming, 0, clock.clone(), meter.clone());
    let replica = Replica {
        stream,
        lease: Some(lease),
        clock,
        meter,
    };
    let answered = replica
        .send(Request::from_parts(parts, upload), switch, grant.ended())
        .await;
    match answered {
        // Nothing listens on the port.
        Err(Refusal::Failed) => Err(Refusal::Devtools),
        answered => answered,
    }
}
