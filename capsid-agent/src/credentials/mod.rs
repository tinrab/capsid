use std::{
    fs::{self, DirBuilder, File},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, PermissionsExt, fchown},
    path::Path,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use capsid_guest::{Error, Result, files::write_atomic, transport::Transport};
use capsid_protocol::{
    guest::PATH_PREFIX,
    identity::{
        BUNDLE_FILE, CERTIFICATE_FILE, CERTIFICATE_PATH, Certificate, CertificateRequest,
        DIRECTORY, Delivery, KEY_FILE, TOKEN_EXTENSION, TOKEN_PATH, Token, TokenFile, TokenRequest,
    },
    ports,
};
use rustix::fs::{Mode, OFlags, open};
use serde::{Serialize, de::DeserializeOwned};

use crate::{identity::Identity, platform};

// How soon a credential the host refused is asked for again.
const RETRY: Duration = Duration::from_secs(2);

// How long one call to the guest API may take.
const CALL_TIMEOUT: Duration = Duration::from_secs(15);

const MAX_REPLY_BYTES: u64 = 64 * 1024;

const FILE_MODE: u32 = 0o400;

const DIRECTORY_MODE: u32 = 0o700;

#[derive(Default)]
struct Progress {
    // Every credential has been written once.
    written: bool,
    error: Option<String>,
}

// Writes the attempt's credentials under the identity directory and renews
// each at half its lifetime, for as long as the guest runs.
pub(crate) struct Renewal(Arc<Mutex<Progress>>);

impl Renewal {
    pub(crate) fn start(
        transport: Transport,
        delivery: Delivery,
        owner: &Identity,
    ) -> Result<Self> {
        let directory = platform::application_root().join(DIRECTORY.trim_start_matches('/'));
        prepare(&directory, owner)?;
        let progress = Arc::new(Mutex::new(Progress::default()));
        let shared = Arc::clone(&progress);
        let owner = (owner.uid.as_raw(), owner.gid.as_raw());
        thread::spawn(move || renew(&transport, &delivery, &directory, owner, &shared));
        Ok(Self(progress))
    }

    // Why the application cannot start yet, or `None` once every credential
    // is in place.
    pub(crate) fn pending(&self) -> Option<String> {
        let progress = capsid_guest::lock(&self.0);
        (!progress.written).then(|| {
            progress
                .error
                .clone()
                .unwrap_or_else(|| "waiting for workload identity credentials".to_owned())
        })
    }
}

fn prepare(directory: &Path, owner: &Identity) -> Result<()> {
    DirBuilder::new()
        .recursive(true)
        .mode(DIRECTORY_MODE)
        .create(directory)?;
    let handle = File::from(open(
        directory,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    fchown(&handle, Some(owner.uid.as_raw()), Some(owner.gid.as_raw()))?;
    fs::set_permissions(directory, fs::Permissions::from_mode(DIRECTORY_MODE))?;
    Ok(())
}

enum Credential<'a> {
    Token(&'a TokenFile),
    Certificate,
}

fn renew(
    transport: &Transport,
    delivery: &Delivery,
    directory: &Path,
    owner: (u32, u32),
    progress: &Mutex<Progress>,
) {
    let mut credentials: Vec<(Credential<'_>, Option<Instant>)> = delivery
        .tokens
        .iter()
        .map(|file| (Credential::Token(file), None))
        .collect();
    if delivery.certificate {
        credentials.push((Credential::Certificate, None));
    }

    let mut written = vec![false; credentials.len()];
    loop {
        let now = Instant::now();
        let mut error = None;
        for (index, (credential, due)) in credentials.iter_mut().enumerate() {
            if due.is_some_and(|due| due > now) {
                continue;
            }

            match write(transport, credential, directory, owner) {
                Ok(expires_at_ms) => {
                    written[index] = true;
                    *due = Some(now + renew_after(wall_ms(), expires_at_ms));
                }
                Err(failure) => {
                    let message =
                        format!("workload identity: {}", capsid_guest::diagnostic(&failure));
                    eprintln!("{message}");
                    error = Some(message);
                    *due = Some(now + RETRY);
                }
            }
        }

        {
            let mut progress = capsid_guest::lock(progress);
            progress.written = written.iter().all(|written| *written);
            if error.is_some() || progress.written {
                progress.error = error;
            }
        }

        let next = credentials
            .iter()
            .filter_map(|(_, due)| *due)
            .min()
            .unwrap_or(now + RETRY);
        thread::sleep(next.saturating_duration_since(Instant::now()));
    }
}

fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

// Half the time a credential has left, so a missed renewal still leaves the
// other half to retry in.
pub(crate) fn renew_after(now_ms: u64, expires_at_ms: u64) -> Duration {
    Duration::from_millis(expires_at_ms.saturating_sub(now_ms) / 2).max(RETRY)
}

// Fetches one credential and replaces its files; returns when it expires.
fn write(
    transport: &Transport,
    credential: &Credential<'_>,
    directory: &Path,
    owner: (u32, u32),
) -> Result<u64> {
    let handle = File::from(open(
        directory,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    match credential {
        Credential::Token(file) => {
            let request = TokenRequest {
                audience: file.audience.clone(),
                lifetime_secs: file.lifetime_secs,
            };
            let token: Token = call(transport, TOKEN_PATH, &request)?;
            let name = format!("{}.{TOKEN_EXTENSION}", file.name);
            replace(&handle, &name, token.token.as_bytes(), owner)?;
            Ok(token.expires_at_ms)
        }
        Credential::Certificate => {
            let issued: Certificate =
                call(transport, CERTIFICATE_PATH, &CertificateRequest::default())?;
            // The key first, so a reader that sees the new certificate finds
            // its key.
            replace(&handle, KEY_FILE, issued.key.as_bytes(), owner)?;
            replace(
                &handle,
                CERTIFICATE_FILE,
                issued.certificate.as_bytes(),
                owner,
            )?;
            replace(&handle, BUNDLE_FILE, issued.bundle.as_bytes(), owner)?;
            Ok(issued.expires_at_ms)
        }
    }
}

pub(crate) fn replace(directory: &File, name: &str, bytes: &[u8], owner: (u32, u32)) -> Result<()> {
    write_atomic(directory, name, bytes, FILE_MODE)?;
    let file = File::from(rustix::fs::openat(
        directory,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    fchown(&file, Some(owner.0), Some(owner.1))?;
    Ok(())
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
    if reply.len() as u64 > MAX_REPLY_BYTES {
        return Err(Error::Invalid("guest API reply is too large"));
    }

    let (status, body) = parse_reply(&reply)?;
    if status != 200 {
        let message = serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|value| value["error"].as_str().map(str::to_owned))
            .unwrap_or_else(|| format!("guest API status {status}"));
        return Err(Error::Rejected(message));
    }
    Ok(serde_json::from_slice(body)?)
}

// The status and body of an HTTP/1.1 reply with a length or read to its end.
pub(crate) fn parse_reply(reply: &[u8]) -> Result<(u16, &[u8])> {
    let end = reply
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or(Error::Invalid("guest API reply has no header end"))?;
    let head = std::str::from_utf8(&reply[..end])
        .map_err(|_| Error::Invalid("guest API reply header is not UTF-8"))?;
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or(Error::Invalid("guest API reply has no status"))?;
    let mut body = &reply[end + 4..];
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err(Error::Invalid("guest API reply is chunked"));
        }

        if name.eq_ignore_ascii_case("content-length") {
            let length: usize = value
                .trim()
                .parse()
                .map_err(|_| Error::Invalid("guest API reply has an invalid length"))?;
            body = body
                .get(..length)
                .ok_or(Error::Invalid("guest API reply ended early"))?;
        }
    }
    Ok((status, body))
}

#[cfg(test)]
mod tests;
