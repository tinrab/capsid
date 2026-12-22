use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        mpsc::{self, Receiver, RecvTimeoutError, Sender},
    },
    thread,
    time::{Duration, Instant},
};

use capsid_guest::{Result, transport::Transport};
use capsid_protocol::{
    identity::{
        BUNDLE_FILE, CERTIFICATE_FILE, CERTIFICATE_PATH, CERTIFICATES_DIRECTORY, Certificate,
        CertificateFile, CertificateRequest, DIRECTORY, Delivery, IssueRequest, Issued, KEY_FILE,
        TOKEN_EXTENSION, TOKEN_PATH, Token, TokenFile, TokenRequest, issue_path,
    },
    time::UnixMillis,
};

use crate::{
    credentials::{
        Delivered, RETRY_DELAY, call, guest_directory, open_directory, prepare, replace,
    },
    identity::Identity,
};

// Writes the attempt's credentials under the identity directory and renews
// each at half its lifetime, for as long as the guest runs.
pub(crate) struct Renewal {
    // Filled once every credential has been written.
    written: Arc<Delivered<()>>,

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
        for file in &delivery.certificates {
            prepare(&certificate_directory(file), owner)?;
        }

        let written = Delivered::new("waiting for workload identity credentials");
        let (refresh, refreshed) = mpsc::channel();
        let shared = Arc::clone(&written);
        let owner = owner.clone();
        thread::Builder::new()
            .name("identity-renewal".into())
            .spawn(move || {
                renew(
                    &transport, &delivery, &directory, &owner, &shared, &refreshed,
                );
            })?;
        Ok(Self { written, refresh })
    }

    // Fetches every credential again at once, since the ones written name an
    // attempt that is no longer this guest's.
    pub(crate) fn refresh(&self) {
        let _ = self.refresh.send(());
    }

    // Why the application cannot start yet, or `None` once every credential
    // is in place.
    pub(crate) fn pending(&self) -> Option<String> {
        self.written.pending()
    }
}

fn certificate_directory(file: &CertificateFile) -> PathBuf {
    guest_directory(CERTIFICATES_DIRECTORY).join(&file.name)
}

enum Credential<'a> {
    Token(&'a TokenFile),
    Certificate,
    Authority(&'a CertificateFile),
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
    written: &Delivered<()>,
    refreshed: &Receiver<()>,
) {
    let certificate = delivery.certificate.then_some(Credential::Certificate);
    let mut schedules: Vec<Schedule<'_>> = delivery
        .tokens
        .iter()
        .map(Credential::Token)
        .chain(certificate)
        .chain(delivery.certificates.iter().map(Credential::Authority))
        .map(|credential| Schedule {
            credential,
            due: None,
            written: false,
        })
        .collect();
    loop {
        let now = Instant::now();
        for schedule in schedules
            .iter_mut()
            .filter(|schedule| schedule.due.is_none_or(|due| due <= now))
        {
            match write(transport, &schedule.credential, directory, owner) {
                Ok(expires_at) => {
                    schedule.written = true;
                    schedule.due = Some(now + renew_after(UnixMillis::now(), expires_at));
                }
                Err(failure) => {
                    match schedule.credential {
                        Credential::Authority(file) => {
                            written.failed(&format!("certificate {}", file.name), &failure);
                        }
                        Credential::Token(_) | Credential::Certificate => {
                            written.failed("workload identity", &failure);
                        }
                    }

                    schedule.due = Some(now + RETRY_DELAY);
                }
            }
        }

        if schedules.iter().all(|schedule| schedule.written) {
            written.deliver(());
        }

        let next = schedules
            .iter()
            .filter_map(|schedule| schedule.due)
            .min()
            .unwrap_or(now + RETRY_DELAY);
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

// Half the time a credential has left, so a missed renewal still leaves the
// other half to retry in.
fn renew_after(now: UnixMillis, expires_at: UnixMillis) -> Duration {
    (expires_at.duration_since(now) / 2).max(RETRY_DELAY)
}

// Fetches one credential and replaces its files; returns when it expires.
fn write(
    transport: &Transport,
    credential: &Credential<'_>,
    directory: &Path,
    owner: &Identity,
) -> Result<UnixMillis> {
    match credential {
        Credential::Token(file) => {
            let request = TokenRequest {
                audience: file.audience.clone(),
                lifetime_seconds: file.lifetime_seconds,
            };
            let token: Token = call(transport, TOKEN_PATH, &request)?;
            let name = format!("{}.{TOKEN_EXTENSION}", file.name);
            replace(
                &open_directory(directory)?,
                &name,
                token.token.as_bytes(),
                owner,
            )?;
            Ok(UnixMillis::from_ms(token.expires_at_ms))
        }
        Credential::Certificate => {
            let issued: Certificate =
                call(transport, CERTIFICATE_PATH, &CertificateRequest::default())?;
            let files = Files {
                certificate: &issued.certificate,
                key: Some(&issued.key),
                bundle: &issued.bundle,
            };
            files.replace(directory, owner)?;
            Ok(UnixMillis::from_ms(issued.expires_at_ms))
        }
        Credential::Authority(file) => {
            let request = IssueRequest {
                names: file.names.clone(),
                csr: None,
                lifetime_seconds: file.lifetime_seconds,
            };
            let issued: Issued = call(transport, &issue_path(&file.ca), &request)?;
            let files = Files {
                certificate: &issued.certificate,
                key: issued.key.as_deref(),
                bundle: &issued.bundle,
            };
            files.replace(&certificate_directory(file), owner)?;
            Ok(UnixMillis::from_ms(issued.expires_at_ms))
        }
    }
}

// The files of one certificate in its directory.
struct Files<'a> {
    certificate: &'a str,

    key: Option<&'a str>,

    bundle: &'a str,
}

impl Files<'_> {
    fn replace(&self, directory: &Path, owner: &Identity) -> Result<()> {
        let handle = open_directory(directory)?;
        // The key first, so a reader that sees the new certificate finds its
        // key.
        if let Some(key) = self.key {
            replace(&handle, KEY_FILE, key.as_bytes(), owner)?;
        }

        replace(
            &handle,
            CERTIFICATE_FILE,
            self.certificate.as_bytes(),
            owner,
        )?;
        replace(&handle, BUNDLE_FILE, self.bundle.as_bytes(), owner)
    }
}

#[cfg(test)]
mod tests;
