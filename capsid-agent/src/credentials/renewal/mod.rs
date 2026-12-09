use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        mpsc::{self, Receiver, RecvTimeoutError, Sender},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use capsid_core::diagnostic;
use capsid_guest::{Result, transport::Transport};
use capsid_protocol::{
    identity::{
        BUNDLE_FILE, CERTIFICATE_FILE, CERTIFICATE_PATH, Certificate, CertificateRequest,
        DIRECTORY, Delivery, KEY_FILE, TOKEN_EXTENSION, TOKEN_PATH, Token, TokenFile, TokenRequest,
    },
    reason,
};

use crate::{
    credentials::{RETRY, call, guest_directory, open_directory, prepare, replace},
    identity::Identity,
};

#[derive(Default)]
struct Progress {
    // Every credential has been written once.
    written: bool,
    error: Option<String>,
}

// Writes the attempt's credentials under the identity directory and renews
// each at half its lifetime, for as long as the guest runs.
pub(crate) struct Renewal {
    progress: Arc<Mutex<Progress>>,
    refresh: Sender<()>,
}

impl Renewal {
    pub(crate) fn start(
        transport: Transport,
        delivery: Delivery,
        owner: &Identity,
    ) -> Result<Self> {
        let directory = guest_directory(DIRECTORY);
        prepare(&directory, owner)?;
        let progress = Arc::new(Mutex::new(Progress::default()));
        let (refresh, refreshed) = mpsc::channel();
        let shared = Arc::clone(&progress);
        let owner = owner.clone();
        thread::spawn(move || {
            renew(
                &transport, &delivery, &directory, &owner, &shared, &refreshed,
            );
        });
        Ok(Self { progress, refresh })
    }

    // Fetches every credential again at once, since the ones written name an
    // attempt that is no longer this guest's.
    pub(crate) fn refresh(&self) {
        let _ = self.refresh.send(());
    }

    // Why the application cannot start yet, or `None` once every credential
    // is in place.
    pub(crate) fn pending(&self) -> Option<String> {
        let progress = capsid_core::sync::lock(&self.progress);
        (!progress.written).then(|| {
            progress
                .error
                .clone()
                .unwrap_or_else(|| "waiting for workload identity credentials".to_owned())
        })
    }
}

enum Credential<'a> {
    Token(&'a TokenFile),
    Certificate,
}

// When a credential is next fetched, and whether it has been written once.
struct Schedule<'a> {
    credential: Credential<'a>,
    due: Option<Instant>,
    written: bool,
}

fn renew(
    transport: &Transport,
    delivery: &Delivery,
    directory: &Path,
    owner: &Identity,
    progress: &Mutex<Progress>,
    refreshed: &Receiver<()>,
) {
    let certificate = delivery.certificate.then_some(Credential::Certificate);
    let mut schedules: Vec<Schedule<'_>> = delivery
        .tokens
        .iter()
        .map(Credential::Token)
        .chain(certificate)
        .map(|credential| Schedule {
            credential,
            due: None,
            written: false,
        })
        .collect();
    loop {
        let now = Instant::now();
        let mut error = None;
        for schedule in schedules
            .iter_mut()
            .filter(|schedule| schedule.due.is_none_or(|due| due <= now))
        {
            match write(transport, &schedule.credential, directory, owner) {
                Ok(expires_at_ms) => {
                    schedule.written = true;
                    schedule.due = Some(now + renew_after(wall_ms(), expires_at_ms));
                }
                Err(failure) => {
                    let message = format!("workload identity: {}", reason::of(&failure));
                    diagnostic::warning!("{message}");
                    error = Some(message);
                    schedule.due = Some(now + RETRY);
                }
            }
        }

        {
            let mut progress = capsid_core::sync::lock(progress);
            progress.written = schedules.iter().all(|schedule| schedule.written);
            // The last failure explains a launch that still waits; a success
            // clears it only once nothing waits.
            if error.is_some() || progress.written {
                progress.error = error;
            }
        }

        let next = schedules
            .iter()
            .filter_map(|schedule| schedule.due)
            .min()
            .unwrap_or(now + RETRY);
        match refreshed.recv_timeout(next.saturating_duration_since(Instant::now())) {
            Ok(()) => {
                for schedule in &mut schedules {
                    schedule.due = None;
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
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
fn renew_after(now_ms: u64, expires_at_ms: u64) -> Duration {
    Duration::from_millis(expires_at_ms.saturating_sub(now_ms) / 2).max(RETRY)
}

// Fetches one credential and replaces its files; returns when it expires.
fn write(
    transport: &Transport,
    credential: &Credential<'_>,
    directory: &Path,
    owner: &Identity,
) -> Result<u64> {
    let handle = open_directory(directory)?;
    match credential {
        Credential::Token(file) => {
            let request = TokenRequest {
                audience: file.audience.clone(),
                lifetime_seconds: file.lifetime_seconds,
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

#[cfg(test)]
mod tests;
