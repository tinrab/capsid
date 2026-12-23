use std::{error::Error as StdError, io};

use http_body_util::{
    BodyExt as _, Empty, Full, LengthLimitError, Limited, combinators::UnsyncBoxBody,
};
use hyper::body::{Body as HttpBody, Bytes};

use crate::error::{Error, Result};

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

#[cfg(test)]
mod tests {
    use std::{
        pin::Pin,
        task::{Context, Poll},
    };

    use capsid_core::{Category, testing::Result};
    use hyper::body::Frame;

    use super::*;

    struct Broken;

    impl HttpBody for Broken {
        type Data = Bytes;

        type Error = io::Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
            Poll::Ready(Some(Err(io::ErrorKind::ConnectionReset.into())))
        }
    }

    #[tokio::test]
    async fn test_a_body_over_its_limit_differs_from_one_that_broke_off() -> Result {
        assert_eq!(read_body(full("four"), 4, "a word").await?, "four");

        let long = read_body(full("fives"), 4, "a word").await;
        assert!(long.is_err_and(|error| {
            error.category() == Category::QuotaExceeded
                && error.to_string() == "a word holds at most 4 bytes"
        }));

        let broken = read_body(Broken, 4, "a word").await;
        assert!(broken.is_err_and(|error| {
            error.category() == Category::InvalidInput && error.to_string() == "a word broke off"
        }));
        Ok(())
    }
}
