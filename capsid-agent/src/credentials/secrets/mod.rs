use std::{
    collections::BTreeMap,
    path::Path,
    str,
    sync::{Arc, Mutex},
    thread,
};

use capsid_core::diagnostic;
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{
    Signal, reason,
    secrets::{
        DIRECTORY, Delivery, OnChange, PATH, SecretBinding, SecretValues, SecretsRequest,
        validate_environment_value,
    },
};
use nix::{sys::signal::killpg, unistd::Pid};

use crate::{
    credentials::{RETRY, call, guest_directory, open_directory, prepare, replace},
    identity::Identity,
    process::to_signal,
};

// How long the host may hold a call until a followed secret changes; it
// holds it for at most its own limit.
const WAIT_MS: u64 = 5_000;

#[derive(Default)]
struct Progress {
    // The values bound to environment variables, once every secret has been
    // delivered.
    environment: Option<BTreeMap<String, String>>,
    error: Option<String>,
    // The main process, which a signal reaction reaches.
    main: Option<Pid>,
}

// Writes the attempt's secret files and keeps them at the newest revision of
// each secret they follow, for as long as the guest runs.
pub(crate) struct Secrets {
    progress: Arc<Mutex<Progress>>,
}

impl Secrets {
    pub(crate) fn start(
        transport: Transport,
        delivery: Delivery,
        owner: &Identity,
    ) -> Result<Self> {
        let directory = guest_directory(DIRECTORY);
        if !delivery.files.is_empty() {
            prepare(&directory, owner)?;
        }

        let progress = Arc::new(Mutex::new(Progress::default()));
        let shared = Arc::clone(&progress);
        let owner = owner.clone();
        thread::spawn(move || deliver(&transport, &delivery, &directory, &owner, &shared));
        Ok(Self { progress })
    }

    // Why the application cannot start yet, or `None` once every secret is in
    // place.
    pub(crate) fn pending(&self) -> Option<String> {
        let progress = capsid_core::sync::lock(&self.progress);
        progress.environment.is_none().then(|| {
            progress
                .error
                .clone()
                .unwrap_or_else(|| "waiting for secrets".to_owned())
        })
    }

    pub(crate) fn environment(&self) -> BTreeMap<String, String> {
        capsid_core::sync::lock(&self.progress)
            .environment
            .clone()
            .unwrap_or_default()
    }

    pub(crate) fn started(&self, main: Pid) {
        capsid_core::sync::lock(&self.progress).main = Some(main);
    }
}

fn deliver(
    transport: &Transport,
    delivery: &Delivery,
    directory: &Path,
    owner: &Identity,
    progress: &Mutex<Progress>,
) {
    // A running process keeps its environment, so only files follow a secret.
    let follows = delivery.files.values().any(SecretBinding::follows);
    let mut known = BTreeMap::new();
    let mut delivered = false;
    loop {
        let request = SecretsRequest {
            known: known.clone(),
            wait_ms: if delivered { WAIT_MS } else { 0 },
        };
        let applied = call(transport, PATH, &request).and_then(|reply: SecretValues| {
            let Changes {
                files,
                environment,
                signals,
            } = changes(delivery, &reply, !delivered)?;
            write(&files, directory, owner)?;
            for (selector, value) in &reply.values {
                known.insert(selector.clone(), value.revision);
            }
            Ok((environment, signals))
        });
        match applied {
            Ok((environment, signals)) => {
                let mut progress = capsid_core::sync::lock(progress);
                progress.error = None;
                signal(progress.main, &signals);
                if !delivered {
                    progress.environment = Some(environment);
                    delivered = true;
                }
            }
            Err(failure) => {
                let message = format!("secrets: {}", reason::of(&failure));
                diagnostic::warning!("{message}");
                capsid_core::sync::lock(progress).error = Some(message);
                thread::sleep(RETRY);
            }
        }

        if delivered && !follows {
            return;
        }
    }
}

// What one reply changes: the files to write, the environment on the first
// reply, and the signals the main process gets after the files change.
struct Changes<'a> {
    files: Vec<(&'a str, &'a [u8])>,
    environment: BTreeMap<String, String>,
    signals: Vec<Signal>,
}

fn changes<'a>(
    delivery: &'a Delivery,
    reply: &'a SecretValues,
    first: bool,
) -> Result<Changes<'a>> {
    let mut changes = Changes {
        files: Vec::new(),
        environment: BTreeMap::new(),
        signals: Vec::new(),
    };
    for (name, binding) in &delivery.environment {
        let selector = binding.selector();
        match reply.values.get(&selector) {
            Some(value) if first => {
                validate_environment_value(&value.value).map_err(|error| {
                    Error::invalid(format!("invalid secret {selector}")).with_source(error)
                })?;
                let text = str::from_utf8(&value.value).map_err(|error| {
                    Error::invalid(format!("invalid secret {selector}")).with_source(error)
                })?;
                changes.environment.insert(name.clone(), text.to_owned());
            }
            // A running process keeps its environment.
            Some(_) => {}
            None if first => return Err(missing(&selector)),
            None => {}
        }
    }

    for (name, binding) in &delivery.files {
        let selector = binding.selector();
        match reply.values.get(&selector) {
            Some(value) => {
                changes.files.push((name, &value.value));
                if let OnChange::Signal(signal) = binding.on_change
                    && !first
                    && !changes.signals.contains(&signal)
                {
                    changes.signals.push(signal);
                }
            }
            None if first => return Err(missing(&selector)),
            None => {}
        }
    }
    Ok(changes)
}

fn missing(selector: &str) -> Error {
    Error::internal(format!("the host did not deliver secret {selector}"))
}

fn write(files: &[(&str, &[u8])], directory: &Path, owner: &Identity) -> Result<()> {
    if files.is_empty() {
        return Ok(());
    }

    let handle = open_directory(directory)?;
    for (name, value) in files {
        replace(&handle, name, value, owner)?;
    }
    Ok(())
}

// Signals the main process's group, as a stop does.
fn signal(main: Option<Pid>, signals: &[Signal]) {
    let Some(main) = main else {
        return;
    };
    for signal in signals {
        if let Ok(signal) = to_signal(signal.number()) {
            let _ = killpg(main, signal);
        }
    }
}

#[cfg(test)]
mod tests;
