use std::io::{Read, Write};

use capsid_core::{
    ErrorReport, diagnostic,
    units::{KIB, bytes_usize},
};
use capsid_guest::{Error, Result};
use capsid_protocol::{guest::HANGUP_HEADER, reason};
use serde_json::Value as Json;

// As much of a request's head as the agent reads to see where it goes.
const MAX_HEAD_BYTES: usize = bytes_usize(64 * KIB);

const MAX_HEADERS: usize = 64;

const READ_CHUNK_BYTES: usize = bytes_usize(8 * KIB);

// The start of a request on the guest API, as far as the agent read it.
pub(crate) struct Head {
    // What was read, which goes to the host unchanged when the request isn't
    // the agent's.
    pub(crate) bytes: Vec<u8>,

    // The length of the head within `bytes`, once it is whole.
    length: Option<usize>,

    method: String,

    path: String,

    content_length: Option<usize>,

    chunked: bool,

    // From `HANGUP_HEADER`: an end of what the client sends means it left.
    hangup: bool,
}

// Reads the head of a request; a head that doesn't parse, or is too long,
// is passed on as it is.
pub(crate) fn read_head(local: &mut impl Read) -> Result<Head> {
    let mut bytes = Vec::new();
    let mut chunk = [0; READ_CHUNK_BYTES];
    loop {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        match request.parse(&bytes) {
            Ok(httparse::Status::Complete(length)) => {
                let header = |name: &str| {
                    request
                        .headers
                        .iter()
                        .find(|header| header.name.eq_ignore_ascii_case(name))
                        .map(|header| String::from_utf8_lossy(header.value).trim().to_owned())
                };
                let content_length = header("content-length")
                    .map(|value| value.parse::<usize>())
                    .transpose()
                    .map_err(|error| Error::invalid("invalid content length").with_source(error))?;
                let chunked = header("transfer-encoding")
                    .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"));
                let hangup = header(HANGUP_HEADER).is_some();
                let (method, path) = (
                    request.method.unwrap_or_default().to_owned(),
                    request.path.unwrap_or_default().to_owned(),
                );
                return Ok(Head {
                    bytes,
                    length: Some(length),
                    method,
                    path,
                    content_length,
                    chunked,
                    hangup,
                });
            }
            Ok(httparse::Status::Partial) if bytes.len() < MAX_HEAD_BYTES => {}
            Ok(httparse::Status::Partial) | Err(_) => return Ok(Head::unread(bytes)),
        }

        let read = local.read(&mut chunk)?;
        if read == 0 {
            return Ok(Head::unread(bytes));
        }

        bytes.extend_from_slice(&chunk[..read]);
    }
}

impl Head {
    // Whether the whole head was read, so the request can be answered here.
    pub(crate) fn whole(&self) -> bool {
        self.length.is_some()
    }

    pub(crate) fn hangup(&self) -> bool {
        self.hangup
    }

    pub(crate) fn method(&self) -> &str {
        &self.method
    }

    pub(crate) fn route(&self) -> (&str, Option<&str>) {
        match self.path.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (self.path.as_str(), None),
        }
    }

    fn unread(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            length: None,
            method: String::new(),
            path: String::new(),
            content_length: None,
            chunked: false,
            hangup: false,
        }
    }
}

pub(crate) struct Answer {
    status: u16,

    body: Option<Json>,
}

impl Answer {
    pub(crate) fn json(body: Json) -> Self {
        Self {
            status: 200,
            body: Some(body),
        }
    }

    pub(crate) fn empty() -> Self {
        Self {
            status: 204,
            body: None,
        }
    }
}

// Answers the request, a failure as its category and reason.
pub(crate) fn reply(local: &mut impl Write, answer: Result<Answer>) {
    let (status, body) = match answer {
        Ok(Answer { status, body }) => (status, body),
        Err(error) => {
            let body = serde_json::json!({
                "failure": error.category(),
                "reason": reason::of(&error),
            });
            (error.category().status(), Some(body))
        }
    };
    if let Err(error) = respond(local, status, body.as_ref()) {
        diagnostic::warning!("guest API response: {}", error.report());
    }
}

pub(crate) fn body(head: &Head, local: &mut impl Read, limit: usize) -> Result<Vec<u8>> {
    if head.chunked {
        return Err(Error::invalid(
            "a request the agent answers carries a content length",
        ));
    }

    let start = head.length.unwrap_or(head.bytes.len());
    let mut body = head.bytes[start..].to_vec();
    let length = head.content_length.unwrap_or_default();
    if length > limit {
        return Err(Error::invalid(format!(
            "this request carries at most {limit} bytes"
        )));
    }

    let mut chunk = [0; READ_CHUNK_BYTES];
    while body.len() < length {
        let read = local.read(&mut chunk)?;
        if read == 0 {
            return Err(Error::invalid("the request ended before its body"));
        }

        body.extend_from_slice(&chunk[..read]);
    }

    body.truncate(length);
    Ok(body)
}

fn respond(local: &mut impl Write, status: u16, body: Option<&Json>) -> Result<()> {
    let body = match body {
        Some(body) => serde_json::to_vec(body)?,
        None => Vec::new(),
    };
    let mut response = format!(
        "HTTP/1.1 {status} {}\r\nconnection: close\r\ncontent-length: {}\r\n",
        status_text(status),
        body.len()
    );
    if !body.is_empty() {
        response.push_str("content-type: application/json\r\n");
    }

    response.push_str("\r\n");
    local.write_all(response.as_bytes())?;
    local.write_all(&body)?;
    local.flush()?;
    Ok(())
}

fn status_text(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        507 => "Insufficient Storage",
        _ => "Status",
    }
}

// The parameters of a query in their order, with their escapes decoded.
pub(crate) fn parameters(query: &str) -> Result<Vec<(String, String)>> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            // A query, unlike a path, writes a space as `+`.
            Ok((
                percent_decode(&name.replace('+', " "))?,
                percent_decode(&value.replace('+', " "))?,
            ))
        })
        .collect()
}

pub(crate) fn percent_decode(text: &str) -> Result<String> {
    let mut decoded = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&byte, after)) = rest.split_first() {
        if byte != b'%' {
            decoded.push(byte);
            rest = after;
            continue;
        }

        let Some(([high, low], after)) =
            after.split_first_chunk::<2>().and_then(|(pair, after)| {
                let digits = [hex_digit(pair[0])?, hex_digit(pair[1])?];
                Some((digits, after))
            })
        else {
            return Err(Error::invalid(
                "a percent sign takes two hexadecimal digits",
            ));
        };
        decoded.push((high << 4) | low);
        rest = after;
    }
    String::from_utf8(decoded)
        .map_err(|error| Error::invalid("a request path is UTF-8").with_source(error))
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_queries_decode_escapes_and_spaces() -> Result {
        assert_eq!(
            parameters("prefix=a%2Fb+c&&limit=3&flag")?,
            [("prefix", "a/b c"), ("limit", "3"), ("flag", "")]
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
        );
        assert_eq!(percent_decode("a+b%C3%A9")?, "a+b\u{e9}");
        Ok(())
    }

    #[test]
    fn test_an_escape_takes_two_hexadecimal_digits() {
        for broken in ["%", "%4", "%+f", "%zz", "%ff"] {
            assert!(percent_decode(broken).is_err(), "{broken}");
        }
    }
}
