mod issued;
mod renewal;
mod secrets;

use std::{
    fs::{self, DirBuilder, File},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, PermissionsExt, fchown},
    path::{Path, PathBuf},
    str,
    time::Duration,
};

use capsid_core::{Category, files, len_u64};
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{guest::PATH_PREFIX, ports};
use rustix::fs::{Mode, OFlags, open, openat};
use serde::{Serialize, de::DeserializeOwned};

pub(crate) use self::{issued::Issued, renewal::Renewal, secrets::Secrets};
use crate::{identity::Identity, platform};

// How soon a call the host refused is made again.
const RETRY: Duration = Duration::from_secs(2);

// How long one call to the guest API may take, a held secrets call included.
const CALL_TIMEOUT: Duration = Duration::from_secs(15);

// Sixteen secret files of 64 KiB and the environment, in base64.
const MAX_REPLY_BYTES: u64 = 4 * 1024 * 1024;

const FILE_MODE: u32 = 0o400;

const DIRECTORY_MODE: u32 = 0o700;

// `directory`, a path in the guest such as `/run/capsid/identity`, under the
// application's root.
fn guest_directory(directory: &str) -> PathBuf {
    platform::application_root().join(directory.trim_start_matches('/'))
}

fn prepare(directory: &Path, owner: &Identity) -> Result<()> {
    DirBuilder::new()
        .recursive(true)
        .mode(DIRECTORY_MODE)
        .create(directory)?;
    chown(&open_directory(directory)?, owner)?;
    fs::set_permissions(directory, fs::Permissions::from_mode(DIRECTORY_MODE))?;
    Ok(())
}

fn open_directory(directory: &Path) -> Result<File> {
    Ok(File::from(open(
        directory,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?))
}

fn chown(file: &File, owner: &Identity) -> Result<()> {
    fchown(file, Some(owner.uid.as_raw()), Some(owner.gid.as_raw()))?;
    Ok(())
}

fn replace(directory: &File, name: &str, bytes: &[u8], owner: &Identity) -> Result<()> {
    files::atomic_write_at(directory, name, FILE_MODE, |file| file.write_all(bytes))?;
    let file = File::from(openat(
        directory,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    chown(&file, owner)
}

// One JSON call to the guest API, made on the host channel like the
// application's own calls, so the host attributes it to this attempt.
fn call<T: DeserializeOwned>(
    transport: &Transport,
    path: &str,
    body: &impl Serialize,
) -> Result<T> {
    let body = serde_json::to_vec(body)?;
    let mut stream = transport.connect(ports::GUEST_API)?;
    stream.set_read_timeout(Some(CALL_TIMEOUT))?;
    stream.set_write_timeout(Some(CALL_TIMEOUT))?;
    write!(
        stream,
        "POST {PATH_PREFIX}{path} HTTP/1.1\r\nHost: capsid\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(&body)?;
    let mut reply = Vec::new();
    stream.take(MAX_REPLY_BYTES + 1).read_to_end(&mut reply)?;
    if len_u64(reply.len()) > MAX_REPLY_BYTES {
        return Err(Error::invalid("guest API reply is too large"));
    }

    let (status, body) = parse_reply(&reply)?;
    if status != 200 {
        let failure = serde_json::from_slice::<serde_json::Value>(body).unwrap_or_default();
        let category = serde_json::from_value(failure["failure"].clone())
            .unwrap_or_else(|_| Category::from_status(status));
        let reason = failure["reason"]
            .as_str()
            .map_or_else(|| format!("guest API status {status}"), str::to_owned);
        return Err(Error::failure(category, reason));
    }
    Ok(serde_json::from_slice(body)?)
}

// The status and body of an HTTP/1.1 reply with a length or read to its end.
fn parse_reply(reply: &[u8]) -> Result<(u16, &[u8])> {
    let end = reply
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| Error::invalid("guest API reply has no header end"))?;
    let head = str::from_utf8(&reply[..end])
        .map_err(|_| Error::invalid("guest API reply header is not UTF-8"))?;
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| Error::invalid("guest API reply has no status"))?;
    let mut body = &reply[end + 4..];
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err(Error::invalid("guest API reply is chunked"));
        }

        if name.eq_ignore_ascii_case("content-length") {
            let length: usize = value
                .trim()
                .parse()
                .map_err(|_| Error::invalid("guest API reply has an invalid length"))?;
            body = body
                .get(..length)
                .ok_or_else(|| Error::invalid("guest API reply ended early"))?;
        }
    }
    Ok((status, body))
}

#[cfg(test)]
mod tests;
