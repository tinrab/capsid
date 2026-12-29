use std::{
    cell::Cell,
    future, iter,
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::{Attachment, Client};
use capsid_core::{Category, ErrorReport as _};
use capsid_error::{Error, Result};
use capsid_host::net::body;
use capsid_model::{InstanceId, SCREEN_PORT, Selector};
use capsid_screen::{Input, Screen, Socket};
use clap::Args;
use hyper::{
    Request, Response, StatusCode,
    header::{self, HeaderName},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::json;
use tokio::{
    fs,
    net::{TcpListener, TcpStream},
    time::{self, Instant},
};

use crate::{instance::forward, output::Output, web_page};

// A sandbox that just started may take this long to start its VNC server.
const START_TIMEOUT: Duration = Duration::from_secs(10);

const RETRY_DELAY: Duration = Duration::from_millis(250);

#[derive(Args)]
pub(crate) struct ScreenArgs {
    #[arg(help = "A sandbox with a VNC server on port 5900; it wakes if it sleeps")]
    target: Selector,

    #[arg(
        long,
        value_name = "FILE",
        help = "Write what the screen shows to a PNG file, and exit"
    )]
    shot: Option<PathBuf>,

    #[arg(
        long,
        conflicts_with = "shot",
        help = "Only print the page's address, which works on this machine alone"
    )]
    print: bool,
}

pub(crate) async fn run(args: ScreenArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let instance = forward::wake(client, &args.target).await?;
    let mut screen = open(client, instance.id).await?;
    if let Some(path) = args.shot {
        let picture = screen.picture().await?.png()?;
        fs::write(&path, picture).await?;
        output.written("the screen", &path)?;
        return Ok(ExitCode::SUCCESS);
    }

    drop(screen);
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).await?;
    let page = Page {
        client,
        instance: instance.id,
        name: instance.spec.name.to_string(),
        authority: listener.local_addr()?.to_string(),
        path: format!("/{}", capsid_oidc::random()?),
    };
    let url = format!("http://{}{}", page.authority, page.path);
    output.line(&json!({ "url": url }), &url)?;
    if !args.print && !web_page::open(&url).await {
        output.progress("no browser could be opened here; open the address yourself");
    }

    output.progress("showing the screen until Ctrl-C");
    forward::listen(listener, "the screen", async |stream| {
        page.serve(stream).await
    })
    .await?;
    Ok(ExitCode::SUCCESS)
}

// Connects to the screen of a sandbox, once its VNC server answers.
pub(crate) async fn open(client: &Client, instance: InstanceId) -> Result<Screen<Attachment>> {
    let until = Instant::now() + START_TIMEOUT;
    loop {
        let stream = client.attach_tcp(instance, SCREEN_PORT).await?;
        match Screen::open(stream).await {
            Err(error) if error.category() == Category::NotFound && Instant::now() < until => {
                time::sleep(RETRY_DELAY).await;
            }
            opened => return Ok(opened?),
        }
    }
}

// The page of a screen on a loopback port. Other users and the pages of other
// sites reach that port too, so the page has an address that can't be guessed,
// and takes a WebSocket only from itself.
struct Page<'a> {
    client: &'a Client,

    instance: InstanceId,

    name: String,

    authority: String,

    path: String,
}

impl Page<'_> {
    async fn serve(&self, stream: TcpStream) -> Result<()> {
        let asked = Cell::new(None);
        let service = service_fn(async |request| {
            let (response, socket) = self.answer(request)?;
            asked.set(socket);
            Ok::<_, Error>(response)
        });
        // The browser may leave at any time.
        let served = http1::Builder::new()
            .serve_connection(TokioIo::new(stream), service)
            .with_upgrades()
            .await;
        match asked.take() {
            Some(socket) if served.is_ok() => self.show(socket).await,
            _ => Ok(()),
        }
    }

    fn answer<B>(&self, mut request: Request<B>) -> Result<(Response<body::Body>, Option<Socket>)> {
        let has = |name: HeaderName, value: &str| {
            let mut values = request.headers().get_all(name).iter();
            values.next().is_some_and(|found| found == value) && values.next().is_none()
        };
        let refused = |status: StatusCode| {
            let mut response = Response::new(body::empty());
            *response.status_mut() = status;
            Ok((response, None))
        };
        if request.uri().path() != self.path || !has(header::HOST, &self.authority) {
            return refused(StatusCode::NOT_FOUND);
        }

        if !capsid_screen::asks_for_socket(&request) {
            return Ok((
                capsid_screen::page(&self.name, Input::Allowed, iter::empty())?,
                None,
            ));
        }

        if !has(header::ORIGIN, &format!("http://{}", self.authority)) {
            return refused(StatusCode::FORBIDDEN);
        }

        let (response, socket) = capsid_screen::switch(&mut request)?;
        Ok((response, Some(socket)))
    }

    async fn show(&self, socket: Socket) -> Result<()> {
        match self.client.attach_tcp(self.instance, SCREEN_PORT).await {
            Ok(screen) => {
                Ok(
                    capsid_screen::bridge(socket, screen, Input::Allowed, future::pending())
                        .await?,
                )
            }
            Err(error) => {
                let reason = error.report().to_string();
                Ok(capsid_screen::refuse(socket, &reason).await?)
            }
        }
    }
}
