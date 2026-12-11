use std::{
    io::{self, Write},
    process::ExitCode,
    str,
};

use capsid_client::Attachment;
use capsid_error::{Error, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const MAX_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;

pub(crate) fn check_request(method: &str, path: &str) -> Result<()> {
    if !path.starts_with('/') || path.contains(['\r', '\n', ' ']) {
        return Err(Error::invalid(
            "the request path starts with / and has no spaces",
        ));
    }

    if method.is_empty() || !method.bytes().all(|byte| byte.is_ascii_uppercase()) {
        return Err(Error::invalid(
            "the request method is an uppercase word such as GET",
        ));
    }
    Ok(())
}

// Sends one request and prints the response body. HTTP/1.0 with
// `Connection: close`, so the response ends with the stream and needs no
// chunked decoding. `headers` are whole header lines, each ending in CRLF.
pub(crate) async fn exchange(
    remote: &mut Attachment,
    method: &str,
    path: &str,
    headers: &str,
    body: &str,
) -> Result<ExitCode> {
    let request = format!(
        "{method} {path} HTTP/1.0\r\n{headers}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    remote.write_all(request.as_bytes()).await?;
    remote.flush().await?;
    let mut response = Vec::new();
    remote
        .take(MAX_RESPONSE_BYTES)
        .read_to_end(&mut response)
        .await?;
    let (status, body) = parse_response(&response)?;
    print_response(status, body)
}

// Prints the body of a response, and its status when it is no success.
pub(crate) fn print_response(status: u16, body: &[u8]) -> Result<ExitCode> {
    io::stdout().write_all(body)?;
    if (200..400).contains(&status) {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!("HTTP status {status}");
        Ok(ExitCode::FAILURE)
    }
}

fn parse_response(response: &[u8]) -> Result<(u16, &[u8])> {
    let malformed = || Error::invalid("the guest sent a malformed HTTP response");
    let end = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(malformed)?;
    let head = str::from_utf8(&response[..end]).map_err(|_| malformed())?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(malformed)?;
    Ok((status, &response[end + 4..]))
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_response_splits_into_status_and_body() -> Result {
        let (status, body) = parse_response(b"HTTP/1.0 404 Not Found\r\nA: b\r\n\r\nmissing")?;
        assert_eq!((status, body), (404, &b"missing"[..]));
        assert!(parse_response(b"HTTP/1.0 200 OK\r\n").is_err());
        assert!(parse_response(b"garbage\r\n\r\n").is_err());
        Ok(())
    }
}
