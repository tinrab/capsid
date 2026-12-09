use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    thread,
};

use capsid_core::diagnostic;
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{
    reason,
    secrets::{
        CredentialBinding, CredentialValues, CredentialsRequest, Part,
        credentials::{DIRECTORY, PATH},
    },
};

use crate::{
    credentials::{RETRY, call, guest_directory, open_directory, prepare, replace},
    identity::Identity,
};

// How long the host may hold a call until every credential is issued.
const WAIT_MS: u64 = 5_000;

#[derive(Default)]
struct Progress {
    // The variables the credentials set, once every one is written.
    environment: Option<BTreeMap<String, String>>,
    waiting: Option<String>,
}

// Writes the credentials issuers create for this attempt, once the host has
// issued all of them. Each is written once: a credential lives as long as
// the attempt.
pub(crate) struct Issued {
    progress: Arc<Mutex<Progress>>,
}

impl Issued {
    pub(crate) fn start(
        transport: Transport,
        bindings: BTreeMap<String, CredentialBinding>,
        owner: &Identity,
    ) -> Result<Self> {
        let directory = guest_directory(DIRECTORY);
        prepare(&directory, owner)?;
        let progress = Arc::new(Mutex::new(Progress::default()));
        let shared = Arc::clone(&progress);
        let owner = owner.clone();
        thread::spawn(move || deliver(&transport, &bindings, &directory, &owner, &shared));
        Ok(Self { progress })
    }

    // Why the application cannot start yet, or `None` once every credential
    // is in place.
    pub(crate) fn pending(&self) -> Option<String> {
        let progress = capsid_core::sync::lock(&self.progress);
        progress.environment.is_none().then(|| {
            progress
                .waiting
                .clone()
                .unwrap_or_else(|| "waiting for credentials".to_owned())
        })
    }

    pub(crate) fn environment(&self) -> BTreeMap<String, String> {
        capsid_core::sync::lock(&self.progress)
            .environment
            .clone()
            .unwrap_or_default()
    }
}

fn deliver(
    transport: &Transport,
    bindings: &BTreeMap<String, CredentialBinding>,
    directory: &Path,
    owner: &Identity,
    progress: &Mutex<Progress>,
) {
    let request = CredentialsRequest { wait_ms: WAIT_MS };
    loop {
        let reply = call(transport, PATH, &request)
            .and_then(|reply: CredentialValues| apply(bindings, &reply, directory, owner));
        match reply {
            Ok(Outcome::Written(environment)) => {
                let mut progress = capsid_core::sync::lock(progress);
                progress.waiting = None;
                progress.environment = Some(environment);
                return;
            }
            // The host held the call as long as it would; ask again.
            Ok(Outcome::Waiting(waiting)) => {
                capsid_core::sync::lock(progress).waiting = Some(waiting)
            }
            Err(failure) => {
                let message = format!("credentials: {}", reason::of(&failure));
                diagnostic::warning!("{message}");
                capsid_core::sync::lock(progress).waiting = Some(message);
                thread::sleep(RETRY);
            }
        }
    }
}

enum Outcome {
    // Every credential is written; the environment they set.
    Written(BTreeMap<String, String>),

    // What the host still waits for.
    Waiting(String),
}

fn apply(
    bindings: &BTreeMap<String, CredentialBinding>,
    reply: &CredentialValues,
    directory: &Path,
    owner: &Identity,
) -> Result<Outcome> {
    if let Some(waiting) = &reply.pending {
        return Ok(Outcome::Waiting(waiting.clone()));
    }

    let mut environment = BTreeMap::new();
    for (name, binding) in bindings {
        let value = reply.values.get(name).ok_or_else(|| {
            Error::internal(format!("the host did not deliver credential {name}"))
        })?;
        let path = directory.join(name);
        prepare(&path, owner)?;
        let handle = open_directory(&path)?;
        for part in Part::ALL {
            replace(
                &handle,
                part.file_name(),
                value.part(part).as_bytes(),
                owner,
            )?;
        }

        for (variable, part) in &binding.environment {
            environment.insert(variable.clone(), value.part(*part).to_owned());
        }
    }
    Ok(Outcome::Written(environment))
}
