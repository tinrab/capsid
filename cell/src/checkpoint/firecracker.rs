//! Bounded synchronous API requests made by the independent VM supervisor.

use super::{TIMEOUT, invalid};
use serde_json::Value;
use std::{
    io::{self, BufRead as _, Read as _, Write as _},
    os::unix::net::UnixStream,
    path::Path,
};

pub(crate) fn request(socket: &Path, method: &str, path: &str, body: &Value) -> io::Result<Value> {
    let bytes = if method == "GET" {
        Vec::new()
    } else {
        serde_json::to_vec(body).map_err(io::Error::other)?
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
        .ok_or_else(|| invalid("invalid Firecracker API status"))?
        .parse()
        .map_err(io::Error::other)?;
    let mut length = 0;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Err(invalid("incomplete Firecracker API headers"));
        }
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse::<usize>().map_err(io::Error::other)?;
        }
    }
    if length > 32 * 1024 {
        return Err(invalid("oversized Firecracker API response"));
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    if !(200..300).contains(&status) {
        return Err(io::Error::other(format!(
            "Firecracker {method} {path} rejected with status {status}"
        )));
    }
    if body.is_empty() {
        Ok(Value::Null)
    } else {
        serde_json::from_slice(&body).map_err(io::Error::other)
    }
}
