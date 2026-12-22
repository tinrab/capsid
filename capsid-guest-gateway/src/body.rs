use axum::body::{self, Body, Bytes};
use capsid_core::find;
use capsid_error::{Error, Result};
use http_body_util::LengthLimitError;

pub(crate) const OCTET_STREAM: &str = "application/octet-stream";

// Reads a request's body whole, telling one over `limit` bytes from one that
// broke off. `what` names the body in either error.
pub async fn read_body(body: Body, limit: usize, what: &str) -> Result<Bytes> {
    body::to_bytes(body, limit).await.map_err(|error| {
        let failure = if find::<LengthLimitError>(&error).is_some() {
            Error::invalid(format!("{what} holds at most {limit} bytes"))
        } else {
            Error::invalid(format!("{what} broke off"))
        };
        failure.with_source(error)
    })
}

#[cfg(test)]
mod tests {
    use std::io;

    use capsid_core::testing::Result;
    use futures_util::stream;

    use super::*;

    #[tokio::test]
    async fn test_a_body_over_its_limit_differs_from_one_that_broke_off() -> Result {
        assert_eq!(read_body(Body::from("four"), 4, "a word").await?, "four");

        let Err(long) = read_body(Body::from("fives"), 4, "a word").await else {
            return Err("a body over the limit was read".into());
        };
        assert_eq!(long.to_string(), "a word holds at most 4 bytes");

        let broken = Body::from_stream(stream::iter([
            Ok("fo"),
            Err(io::Error::from(io::ErrorKind::ConnectionReset)),
        ]));
        let Err(broken) = read_body(broken, 4, "a word").await else {
            return Err("a broken body was read".into());
        };
        assert_eq!(broken.to_string(), "a word broke off");
        Ok(())
    }
}
