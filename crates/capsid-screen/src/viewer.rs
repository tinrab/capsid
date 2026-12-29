use std::{borrow::Cow, future, sync::LazyLock, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_core::units::{KIB, MIB, bytes_usize};
use capsid_host::{
    Error, Result,
    net::body::{self, Body},
    with_deadline,
};
use futures_util::{SinkExt as _, StreamExt as _};
use hyper::{
    Method, Request, Response, StatusCode,
    header::{self, HeaderValue},
    upgrade::{self, OnUpgrade, Upgraded},
};
use hyper_util::rt::TokioIo;
use sha2::{Digest as _, Sha256};
use tokio::io::{self, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        self, Message,
        handshake::derive_accept_key,
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};

use crate::viewing::{Asked, Shown};

const WEBSOCKET: &str = "websocket";

const WEBSOCKET_VERSION: &str = "13";

// What a browser sends at once: keys, the pointer, and a clipboard.
const MAX_MESSAGE_BYTES: usize = bytes_usize(4 * MIB);

const CHUNK_BYTES: usize = bytes_usize(64 * KIB);

// What the close frame of a WebSocket holds beside its code.
const MAX_REASON_BYTES: usize = 123;

// A browser may have stopped reading.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

// The page with noVNC in it, which `viewer/` generates.
const PAGE: &str = include_str!("viewer.html");

// Where the page takes the name of the sandbox from.
const UNNAMED: &str = r#"data-name="""#;

// Whether whoever looks at a screen may also use it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Input {
    Allowed,
    Refused,
}

// The page runs only its own script, and connects only to where it came from.
static POLICY: LazyLock<Option<String>> = LazyLock::new(|| {
    let digest = |start: &str, end: &str| {
        let (_, rest) = PAGE.split_once(start)?;
        let (content, _) = rest.split_once(end)?;
        Some(STANDARD.encode(Sha256::digest(content)))
    };
    Some(format!(
        "default-src 'none'; script-src 'sha256-{}'; style-src 'sha256-{}'; connect-src 'self'; \
         img-src data: blob:; base-uri 'none'; form-action 'none'",
        digest(r#"<script type="module">"#, "</script>")?,
        digest("<style>", "</style>")?
    ))
});

// The page that shows the screen of `sandbox`; it opens a WebSocket at its own
// address. Pages of `embedders`, which are origins, may show it in a frame.
pub fn page<'a>(
    sandbox: &str,
    input: Input,
    embedders: impl Iterator<Item = &'a str>,
) -> Result<Response<Body>> {
    let policy = POLICY
        .as_deref()
        .ok_or_else(|| Error::internal("the page of the screens has no script or style"))?;
    let embedders: Vec<_> = embedders.collect();
    let embedders = if embedders.is_empty() {
        "'none'".to_owned()
    } else {
        embedders.join(" ")
    };
    let policy = HeaderValue::from_str(&format!("{policy}; frame-ancestors {embedders}"))
        .map_err(|error| Error::invalid("invalid origin").with_source(error))?;
    let view_only = match input {
        Input::Allowed => "",
        Input::Refused => " data-view-only",
    };
    let mut response = Response::new(body::full(PAGE.replacen(
        UNNAMED,
        &format!(r#"data-name="{}"{view_only}"#, escaped(sandbox)),
        1,
    )));
    let headers = response.headers_mut();
    for (name, value) in [
        (
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        ),
        (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        (
            header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        ),
        (header::CONTENT_SECURITY_POLICY, policy),
    ] {
        headers.insert(name, value);
    }
    Ok(response)
}

fn escaped(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
}

pub fn asks_for_socket<B>(request: &Request<B>) -> bool {
    request
        .headers()
        .get(header::UPGRADE)
        .is_some_and(|protocol| {
            protocol
                .as_bytes()
                .eq_ignore_ascii_case(WEBSOCKET.as_bytes())
        })
}

// A browser's end of a screen, once the response reached it.
pub struct Socket(OnUpgrade);

// Accepts the WebSocket that the page opens.
pub fn switch<B>(request: &mut Request<B>) -> Result<(Response<Body>, Socket)> {
    let headers = request.headers();
    let version = headers.get(header::SEC_WEBSOCKET_VERSION);
    let key = headers
        .get(header::SEC_WEBSOCKET_KEY)
        .filter(|_| {
            request.method() == Method::GET
                && version.is_some_and(|version| version == WEBSOCKET_VERSION)
        })
        .ok_or_else(|| {
            Error::invalid(format!(
                "a WebSocket names version {WEBSOCKET_VERSION} and a key"
            ))
        })?;
    let accept = HeaderValue::from_str(&derive_accept_key(key.as_bytes()))
        .map_err(|error| Error::invalid("invalid WebSocket key").with_source(error))?;
    let mut response = Response::new(body::empty());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let headers = response.headers_mut();
    headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(header::UPGRADE, HeaderValue::from_static(WEBSOCKET));
    headers.insert(header::SEC_WEBSOCKET_ACCEPT, accept);
    Ok((response, Socket(upgrade::on(request))))
}

impl Socket {
    async fn open(self) -> Result<WebSocketStream<TokioIo<Upgraded>>> {
        let upgraded = self
            .0
            .await
            .map_err(|error| Error::busy("the browser left").with_source(error))?;
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES));
        Ok(
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(config))
                .await,
        )
    }
}

fn closing(reason: &str) -> Message {
    let end = reason.floor_char_boundary(MAX_REASON_BYTES);
    Message::Close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: reason[..end].to_owned().into(),
    }))
}

// Ends a socket with a reason, which the page shows.
pub async fn refuse(socket: Socket, reason: &str) -> Result<()> {
    let mut socket = socket.open().await?;
    socket.send(closing(reason)).await.map_err(broken)
}

// Joins a browser with the VNC server at the other end of `screen` until one
// of them leaves, or `ended` returns.
pub async fn bridge<S>(
    socket: Socket,
    screen: S,
    input: Input,
    ended: impl Future<Output = ()>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite,
{
    let (mut sink, mut source) = socket.open().await?.split();
    let (mut pictures, mut controls) = io::split(screen);
    let mut asked = (input == Input::Refused).then(Asked::default);
    let mut watched = (input == Input::Refused).then(Shown::default);
    let showing = async {
        let mut chunk = vec![0; CHUNK_BYTES];
        let mut shown = false;
        loop {
            // A sandbox that stops may cut the connection anywhere.
            let read = pictures.read(&mut chunk).await.unwrap_or_default();
            if read == 0 {
                break;
            }

            shown = true;
            let passed = match &mut watched {
                Some(watched) => watched.pass(&chunk[..read]),
                None => Some(chunk[..read].to_vec()),
            };
            let Some(passed) = passed else {
                return Ok(Some(
                    "The VNC server sent what a link to watch can't pass on.",
                ));
            };
            if !passed.is_empty() {
                sink.send(Message::binary(passed)).await?;
            }
        }

        Ok(Some(if shown {
            "The sandbox closed the connection. It may have stopped."
        } else {
            "The sandbox has no screen: no VNC server answers on its port 5900."
        }))
    };
    let steering = async {
        while let Some(message) = source.next().await {
            match message? {
                Message::Binary(bytes) => {
                    let passed = match &mut asked {
                        Some(asked) => asked.pass(&bytes).map(Cow::Owned),
                        None => Some(Cow::Borrowed(&*bytes)),
                    };
                    let Some(passed) = passed else {
                        return Ok(Some("This link only shows the screen."));
                    };
                    if deliver(&mut controls, &passed).await.is_err() {
                        // The other half says why.
                        future::pending::<()>().await;
                    }
                }
                Message::Close(_) => return Ok(None),
                _ => {}
            }
        }
        Ok(None)
    };
    let reason = tokio::select! {
        shown = showing => shown,
        steered = steering => steered,
        () = ended => Ok(Some("This link no longer works.")),
    }
    .map_err(broken)?;
    let Some(reason) = reason else {
        return Ok(());
    };
    with_deadline(
        CLOSE_TIMEOUT,
        "closing a screen",
        sink.send(closing(reason)),
    )
    .await?
    .map_err(broken)
}

// A stream to another host keeps what isn't flushed.
async fn deliver(input: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    input.write_all(bytes).await?;
    input.flush().await
}

fn broken(error: tungstenite::Error) -> Error {
    Error::busy("the browser left").with_source(error)
}
