use std::{
    io::{Read, Write},
    time::Duration,
};

use capsid_core::{Category, len_u64};
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{guest::PATH_PREFIX, ports};
use serde_json::Value as Json;

const MAX_HEADERS: usize = 64;

// One of the agent's own requests to the guest API, made on the host channel
// like the application's, so the host attributes it to this attempt.
pub(crate) struct Request<'a> {
    pub(crate) method: &'a str,

    // Under `PATH_PREFIX`.
    pub(crate) path: &'a str,

    pub(crate) content_type: &'a str,

    pub(crate) body: &'a [u8],

    // How long the host may take none of the request, or say nothing.
    pub(crate) timeout: Duration,

    pub(crate) max_reply_bytes: u64,
}

impl Request<'_> {
    // Sends the request and reads the answer to the end; the host closes each
    // connection after one answer.
    pub(crate) fn send(&self, transport: &Transport) -> Result<Reply> {
        let mut stream = transport.open(ports::GUEST_API)?;
        stream.set_read_timeout(Some(self.timeout))?;
        stream.set_write_timeout(Some(self.timeout))?;
        let head = format!(
            "{} {PATH_PREFIX}{} HTTP/1.1\r\nhost: capsid\r\nconnection: close\r\ncontent-type: {}\r\ncontent-length: {}\r\n\r\n",
            self.method,
            self.path,
            self.content_type,
            self.body.len()
        );
        stream.write_all(head.as_bytes())?;
        stream.write_all(self.body)?;
        stream.flush()?;
        let mut answer = Vec::new();
        stream
            .take(self.max_reply_bytes.saturating_add(1))
            .read_to_end(&mut answer)?;
        if len_u64(answer.len()) > self.max_reply_bytes {
            return Err(Error::internal(format!(
                "the guest API's reply exceeds {} bytes",
                self.max_reply_bytes
            )));
        }
        Reply::parse(&answer)
    }
}

#[derive(Debug)]
pub(crate) struct Reply {
    pub(crate) status: u16,

    headers: Vec<(String, String)>,

    pub(crate) body: Vec<u8>,
}

impl Reply {
    // An HTTP/1.1 reply with a length, or read to its end.
    fn parse(answer: &[u8]) -> Result<Self> {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut response = httparse::Response::new(&mut headers);
        let length = match response.parse(answer) {
            Ok(httparse::Status::Complete(length)) => length,
            Ok(httparse::Status::Partial) => return Err(ended_early()),
            Err(error) => {
                return Err(
                    Error::internal("the guest API's reply did not parse").with_source(error)
                );
            }
        };
        let mut reply = Self {
            status: response.code.unwrap_or_default(),
            headers: response
                .headers
                .iter()
                .map(|header| {
                    (
                        header.name.to_owned(),
                        String::from_utf8_lossy(header.value).trim().to_owned(),
                    )
                })
                .collect(),
            body: answer[length..].to_vec(),
        };
        if reply.header("transfer-encoding").is_some() {
            return Err(Error::internal("the guest API's reply is chunked"));
        }

        let declared = reply
            .header("content-length")
            .map(str::parse::<usize>)
            .transpose()
            .map_err(|error| {
                Error::internal("the guest API's reply has an invalid length").with_source(error)
            })?;
        if let Some(declared) = declared {
            if reply.body.len() < declared {
                return Err(ended_early());
            }

            reply.body.truncate(declared);
        }
        Ok(reply)
    }

    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    // An answer that is no success as the failure it carries.
    pub(crate) fn success(self) -> Result<Self> {
        if (200..300).contains(&self.status) {
            return Ok(self);
        }

        let failure: Json = serde_json::from_slice(&self.body).unwrap_or_default();
        let category = failure["failure"]
            .as_str()
            .and_then(Category::from_name)
            .unwrap_or_else(|| Category::from_status(self.status));
        let reason = failure["reason"].as_str().map_or_else(
            || format!("the guest API answered {}", self.status),
            str::to_owned,
        );
        Err(Error::failure(category, reason))
    }
}

fn ended_early() -> Error {
    Error::busy("the guest API's reply ended early")
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_replies_parse_with_a_length_or_to_their_end() -> Result {
        let reply =
            Reply::parse(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nX-Next: 7\r\n\r\n{}extra")?;
        assert_eq!((reply.status, reply.body.as_slice()), (200, &b"{}"[..]));
        assert_eq!(reply.header("x-next"), Some("7"));
        let closed = Reply::parse(b"HTTP/1.1 204 No Content\r\n\r\n")?;
        assert_eq!((closed.status, closed.body.len()), (204, 0));
        for broken in [
            &b"HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\n{}"[..],
            b"HTTP/1.1 200 OK\r\ncontent-length: two\r\n\r\n",
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n",
            b"HTTP/1.1 200 OK\r\n",
        ] {
            assert!(Reply::parse(broken).is_err());
        }
        Ok(())
    }

    #[test]
    fn test_a_refusal_carries_the_hosts_category_and_reason() -> Result {
        let refused = Reply::parse(
            b"HTTP/1.1 409 Conflict\r\n\r\n{\"failure\":\"quota_exceeded\",\"reason\":\"too many\"}",
        )?;
        let error = refused.success().err().ok_or("the refusal succeeded")?;
        assert_eq!(error.category(), Category::QuotaExceeded);
        assert_eq!(error.to_string(), "too many");

        let unexplained = Reply::parse(b"HTTP/1.1 503 Service Unavailable\r\n\r\nbusy")?;
        let error = unexplained.success().err().ok_or("the refusal succeeded")?;
        assert_eq!(error.category(), Category::Busy);
        Ok(())
    }
}
