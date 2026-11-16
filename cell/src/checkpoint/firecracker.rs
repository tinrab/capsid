use std::{
    io::{self, BufRead as _, Read as _, Write as _},
    os::unix::net::UnixStream,
    path::Path,
};

use serde_json::Value;

use super::TIMEOUT;
use crate::error::{Error, Result};

pub(crate) fn request(socket: &Path, method: &str, path: &str, body: &Value) -> Result<Value> {
    let bytes = if method == "GET" {
        Vec::new()
    } else {
        serde_json::to_vec(body)?
    };
    let mut socket = UnixStream::connect(socket)?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    write!(
        socket,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        bytes.len()
    )?;
    socket.write_all(&bytes)?;
    socket.flush()?;
    let mut reader = io::BufReader::new(socket.take(64 * 1024));
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let status: u16 = line
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .ok_or_else(|| Error::invalid("invalid Firecracker API status"))?;
    let mut length = 0;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Err(Error::invalid("incomplete Firecracker API headers"));
        }

        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value
                .trim()
                .parse::<usize>()
                .map_err(|_| Error::invalid("invalid Firecracker API content length"))?;
        }
    }

    if length > 32 * 1024 {
        return Err(Error::invalid("oversized Firecracker API response"));
    }

    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    if !(200..300).contains(&status) {
        return Err(Error::internal(format!(
            "the Firecracker API rejected {method} {path} with status {status}"
        )));
    }
    if body.is_empty() {
        Ok(Value::Null)
    } else {
        Ok(serde_json::from_slice(&body)?)
    }
}
