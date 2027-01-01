use std::{
    error, mem,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use capsid_core::len_u64;
use http_body_util::BodyExt as _;
use hyper::body::{Body as HttpBody, Bytes, Frame, Incoming, SizeHint};
use tokio::{
    runtime::Handle,
    sync::{OwnedSemaphorePermit, mpsc},
    time,
};

// How long a request's body that its handler left unread is still read, so
// that closing the connection doesn't reset it before the client has the
// answer.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, thiserror::Error)]
pub(crate) enum BodyError {
    // The side that writes it went without saying the end.
    #[error("the body broke off")]
    Broken,

    #[error("the body broke off")]
    Transport(#[source] Box<dyn error::Error + Send + Sync>),
}

impl BodyError {
    pub(crate) fn transport(source: impl error::Error + Send + Sync + 'static) -> Self {
        Self::Transport(Box::new(source))
    }
}

pub(crate) type Stream = Pin<Box<dyn HttpBody<Data = Bytes, Error = BodyError> + Send + Sync>>;

// The body of a request or a response, as it passes between a script, its
// client, and the servers it calls.
pub(crate) enum Body {
    Whole(Bytes),

    Stream(Stream),
}

impl Default for Body {
    fn default() -> Self {
        Self::Whole(Bytes::new())
    }
}

impl From<Vec<u8>> for Body {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Whole(bytes.into())
    }
}

impl From<String> for Body {
    fn from(text: String) -> Self {
        Self::Whole(text.into())
    }
}

impl Body {
    // A body that something else writes; one that already ended is whole.
    pub(crate) fn stream(
        body: impl HttpBody<Data = Bytes, Error = BodyError> + Send + Sync + 'static,
    ) -> Self {
        if body.is_end_stream() {
            return Self::default();
        }
        Self::Stream(Box::pin(body))
    }

    pub(crate) fn fetched(response: reqwest::Response) -> Self {
        Self::stream(reqwest::Body::from(response).map_err(BodyError::transport))
    }

    // Keeps `permit` until the body was read to its end or dropped.
    pub(crate) fn holding(self, permit: Option<OwnedSemaphorePermit>) -> Self {
        match self {
            Self::Stream(stream) => Self::Stream(Box::pin(Holding {
                stream,
                _permit: permit,
            })),
            whole @ Self::Whole(_) => whole,
        }
    }

    pub(crate) async fn collect(self) -> Result<Bytes, BodyError> {
        match self {
            Self::Whole(bytes) => Ok(bytes),
            Self::Stream(stream) => Ok(stream.collect().await?.to_bytes()),
        }
    }
}

impl HttpBody for Body {
    type Data = Bytes;

    type Error = BodyError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BodyError>>> {
        match &mut *self {
            Self::Whole(bytes) => {
                let bytes = mem::take(bytes);
                Poll::Ready((!bytes.is_empty()).then(|| Ok(Frame::data(bytes))))
            }
            Self::Stream(stream) => stream.as_mut().poll_frame(context),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Whole(bytes) => bytes.is_empty(),
            Self::Stream(stream) => stream.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Whole(bytes) => SizeHint::with_exact(len_u64(bytes.len())),
            Self::Stream(stream) => stream.size_hint(),
        }
    }
}

struct Holding {
    stream: Stream,

    _permit: Option<OwnedSemaphorePermit>,
}

impl HttpBody for Holding {
    type Data = Bytes;

    type Error = BodyError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BodyError>>> {
        self.stream.as_mut().poll_frame(context)
    }

    fn is_end_stream(&self) -> bool {
        self.stream.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.stream.size_hint()
    }
}

enum Piece {
    Data(Bytes),

    End,
}

// A body that a script writes, with room for one piece, so a slow reader
// slows the script. A writer that is dropped before it ends the body breaks
// it off.
pub(crate) fn channel() -> (Writer, Reader) {
    let (sender, pieces) = mpsc::channel(1);
    let finished = Arc::new(AtomicBool::new(false));
    (
        Writer {
            sender,
            finished: Arc::clone(&finished),
        },
        Reader {
            pieces,
            finished,
            length: None,
        },
    )
}

#[derive(Debug, thiserror::Error)]
#[error("nobody reads the body any more")]
pub(crate) struct Left;

#[derive(Clone)]
pub(crate) struct Writer {
    sender: mpsc::Sender<Piece>,

    finished: Arc<AtomicBool>,
}

impl Writer {
    pub(crate) async fn write(&self, data: Bytes) -> Result<(), Left> {
        // no-slop-allow: no-discarded-error -- it holds only the piece that was not sent
        self.sender.send(Piece::Data(data)).await.map_err(|_| Left)
    }

    pub(crate) async fn end(&self) -> Result<(), Left> {
        match self.sender.send(Piece::End).await {
            Err(_) if !self.finished.load(Ordering::Acquire) => Err(Left),
            _ => Ok(()),
        }
    }

    // Whether the reader went before it had the whole body.
    pub(crate) fn left(&self) -> bool {
        self.sender.is_closed() && !self.finished.load(Ordering::Acquire)
    }
}

pub(crate) struct Reader {
    pieces: mpsc::Receiver<Piece>,

    finished: Arc<AtomicBool>,

    // What is left of the length that the message's headers give, after
    // which HTTP reads no further.
    length: Option<u64>,
}

impl Reader {
    // One of a body that has ended, which names no length of its own, as the
    // answer to a HEAD request.
    pub(crate) fn ended() -> Self {
        let (_, reader) = channel();
        reader.finished.store(true, Ordering::Release);
        reader
    }

    // Takes the length from the message's headers, when they give one.
    pub(crate) fn with_length(mut self, headers: &[(String, String)]) -> Self {
        self.length = headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.parse().ok());
        if self.length == Some(0) {
            self.finished.store(true, Ordering::Release);
        }
        self
    }
}

impl HttpBody for Reader {
    type Data = Bytes;

    type Error = BodyError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BodyError>>> {
        self.pieces.poll_recv(context).map(|piece| match piece {
            Some(Piece::Data(data)) => {
                if let Some(length) = &mut self.length {
                    *length = length.saturating_sub(len_u64(data.len()));
                    if *length == 0 {
                        self.finished.store(true, Ordering::Release);
                    }
                }
                Some(Ok(Frame::data(data)))
            }
            Some(Piece::End) => {
                self.finished.store(true, Ordering::Release);
                self.pieces.close();
                None
            }
            None if self.finished.load(Ordering::Acquire) => None,
            None => Some(Err(BodyError::Broken)),
        })
    }
}

// The body of a request on the control port. What a handler leaves unread is
// read and dropped for a moment.
pub(crate) struct Upload {
    body: Option<Incoming>,

    // The connection's runtime, since a script drops its request on another.
    runtime: Handle,
}

impl Upload {
    pub(crate) fn new(body: Incoming) -> Self {
        Self {
            body: Some(body),
            runtime: Handle::current(),
        }
    }
}

impl HttpBody for Upload {
    type Data = Bytes;

    type Error = BodyError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BodyError>>> {
        let Some(body) = &mut self.body else {
            return Poll::Ready(None);
        };
        let frame = Pin::new(body).poll_frame(context);
        if matches!(frame, Poll::Ready(None | Some(Err(_)))) {
            self.body = None;
        }
        frame.map(|frame| frame.map(|frame| frame.map_err(BodyError::transport)))
    }

    fn is_end_stream(&self) -> bool {
        self.body.as_ref().is_none_or(HttpBody::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        self.body
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), HttpBody::size_hint)
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        let Some(mut body) = self.body.take().filter(|body| !body.is_end_stream()) else {
            return;
        };
        self.runtime.spawn(async move {
            let drain = async { while let Some(Ok(_)) = body.frame().await {} };
            let _ = time::timeout(DRAIN_TIMEOUT, drain).await;
        });
    }
}
