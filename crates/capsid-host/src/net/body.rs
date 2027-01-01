use std::{
    error::Error as StdError,
    io::{self, Read},
};

use capsid_core::units::{KIB, bytes_usize};
use futures_util::{Stream, stream};
use http_body_util::{
    BodyExt as _, Empty, Full, LengthLimitError, Limited, combinators::UnsyncBoxBody,
};
use hyper::body::{Body as HttpBody, Bytes};
use tokio::task;

use crate::error::{Error, Result};

const PIECE_BYTES: usize = bytes_usize(64 * KIB);

// The body of a request or a response, whatever it is made of.
pub type Body = UnsyncBoxBody<Bytes, io::Error>;

pub fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

pub fn empty() -> Body {
    Empty::new().map_err(|never| match never {}).boxed_unsync()
}

// Passes a body on as it arrives, such as the one of a request to forward.
pub fn passed<B>(body: B) -> Body
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    body.map_err(io::Error::other).boxed_unsync()
}

// What `source` holds, read away from the threads that serve connections.
pub fn read_pieces(
    source: impl Read + Send + 'static,
) -> impl Stream<Item = io::Result<Bytes>> + Send {
    stream::try_unfold(source, |mut source| async {
        let (piece, source) = task::spawn_blocking(move || {
            let mut piece = vec![0; PIECE_BYTES];
            let count = source.read(&mut piece)?;
            piece.truncate(count);
            io::Result::Ok((piece, source))
        })
        .await??;
        Ok((!piece.is_empty()).then(|| (Bytes::from(piece), source)))
    })
}

// Reads a whole body of at most `limit` bytes. `what` names it in errors, such
// as "a piece of a file".
pub async fn read_body<B>(body: B, limit: usize, what: &str) -> Result<Bytes>
where
    B: HttpBody<Data = Bytes>,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    match Limited::new(body, limit).collect().await {
        Ok(whole) => Ok(whole.to_bytes()),
        Err(error) => {
            let refusal = if error.is::<LengthLimitError>() {
                Error::quota_exceeded(format!("{what} holds at most {limit} bytes"))
            } else {
                Error::invalid(format!("{what} broke off"))
            };
            Err(refusal.with_source(error))
        }
    }
}
