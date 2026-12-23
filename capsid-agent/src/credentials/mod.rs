mod issued;
mod renewal;
mod secrets;

use std::{
    fs::{self, DirBuilder, File},
    io::Write,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::{diagnostic, files, sync::lock, units::MIB};
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::reason;
use rustix::fs::{Mode, OFlags, fchown, open, openat};
use serde::{Serialize, de::DeserializeOwned};

pub(crate) use self::{issued::Issued, renewal::Renewal, secrets::Secrets};
use crate::{guest_api::Request, identity::Identity, platform};

// How soon a call the host refused is made again.
const RETRY_DELAY: Duration = Duration::from_secs(2);

// How long one call to the guest API may take, a held secrets call included.
const CALL_TIMEOUT: Duration = Duration::from_secs(15);

// Sixteen secret files of 64 KiB and the environment, in base64.
const MAX_REPLY_BYTES: u64 = 4 * MIB;

// How long the host may hold a call for a change; it holds it for at most its
// own limit.
const WAIT_MS: u64 = 5_000;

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
    fchown(file, Some(owner.uid), Some(owner.gid))?;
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

// One JSON call to the guest API.
fn call<T: DeserializeOwned>(
    transport: &Transport,
    path: &str,
    body: &impl Serialize,
) -> Result<T> {
    let request = Request {
        method: "POST",
        path,
        content_type: "application/json",
        body: &serde_json::to_vec(body)?,
        timeout: CALL_TIMEOUT,
        max_reply_bytes: MAX_REPLY_BYTES,
    };
    let reply = request.send(transport)?.success()?;
    Ok(serde_json::from_slice(&reply.body)?)
}

// What a thread delivers before the application starts, shared with the agent
// that waits for it.
struct Delivered<T> {
    // What the agent says it waits for until the thread knows more.
    waiting_for: &'static str,

    progress: Mutex<Progress<T>>,
}

struct Progress<T> {
    value: Option<T>,

    // Why there is no value yet, once the thread knows.
    reason: Option<String>,
}

impl<T: Clone + Default> Delivered<T> {
    fn new(waiting_for: &'static str) -> Arc<Self> {
        Arc::new(Self {
            waiting_for,
            progress: Mutex::new(Progress {
                value: None,
                reason: None,
            }),
        })
    }

    // Why the application cannot start yet, or `None` once the value is there.
    fn pending(&self) -> Option<String> {
        let progress = lock(&self.progress);
        progress.value.is_none().then(|| {
            progress
                .reason
                .clone()
                .unwrap_or_else(|| self.waiting_for.to_owned())
        })
    }

    // The value, or an empty one before it is there.
    fn value(&self) -> T {
        lock(&self.progress).value.clone().unwrap_or_default()
    }

    fn deliver(&self, value: T) {
        lock(&self.progress).value = Some(value);
    }

    fn wait(&self, reason: String) {
        lock(&self.progress).reason = Some(reason);
    }

    // Reports a failure, which explains the wait until the next one.
    fn failed(&self, what: &str, error: &Error) {
        let message = format!("{what}: {}", reason::of(error));
        diagnostic::warning!("{message}");
        self.wait(message);
    }
}

#[cfg(test)]
mod tests;
