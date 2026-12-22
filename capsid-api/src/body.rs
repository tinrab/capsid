use std::error::Error as StdError;

use axum::body::{self, Body, Bytes};
use capsid_error::{Error, Result};
use http_body_util::LengthLimitError;

use crate::conversion::to_usize;

// Reads a whole body of at most `limit` bytes. `what` names it in errors, such
// as "a piece of a file".
pub(crate) async fn read_body(body: Body, limit: u64, what: &str) -> Result<Bytes> {
    body::to_bytes(body, to_usize(limit, "body limit")?)
        .await
        .map_err(|error| {
            let too_long = error
                .source()
                .is_some_and(<dyn StdError + 'static>::is::<LengthLimitError>);
            let refusal = if too_long {
                Error::quota_exceeded(format!("{what} holds at most {limit} bytes"))
            } else {
                Error::invalid(format!("{what} broke off"))
            };
            refusal.with_source(error)
        })
}

#[cfg(test)]
mod tests {
    use std::io;

    use capsid_core::{Category, testing::Result};
    use futures_util::stream;

    use super::*;

    #[tokio::test]
    async fn test_a_body_over_its_limit_differs_from_one_that_broke_off() -> Result {
        let whole = read_body(Body::from("1234"), 4, "a test").await?;
        assert_eq!(whole, "1234");
        let long = read_body(Body::from("12345"), 4, "a test").await;
        assert!(long.is_err_and(|error| error.category() == Category::QuotaExceeded));
        let broken = Body::from_stream(stream::iter([
            Ok(Bytes::from_static(b"1")),
            Err(io::Error::from(io::ErrorKind::ConnectionReset)),
        ]));
        let broken = read_body(broken, 4, "a test").await;
        assert!(broken.is_err_and(|error| error.category() == Category::InvalidInput));
        Ok(())
    }
}
