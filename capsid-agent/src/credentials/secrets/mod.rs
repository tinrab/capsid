use std::{
    collections::BTreeMap,
    path::Path,
    str,
    sync::{Arc, Mutex},
    thread,
};

use capsid_core::sync::lock;
use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{
    Signal,
    secrets::{
        DIRECTORY, Delivery, OnChange, PATH, SecretBinding, SecretValues, SecretsRequest,
        validate_environment_value,
    },
};
use rustix::process::{Pid, kill_process_group};

use crate::{
    credentials::{
        Delivered, RETRY_DELAY, WAIT_MS, call, guest_directory, open_directory, prepare, replace,
    },
    identity::Identity,
    process::to_signal,
};

// Writes the attempt's secret files and keeps them at the newest revision of
// each secret they follow, for as long as the guest runs.
pub(crate) struct Secrets {
    // The values bound to environment variables, once every secret has been
    // delivered.
    environment: Arc<Delivered<BTreeMap<String, String>>>,

    // The main process, which a signal reaction reaches.
    main: Arc<Mutex<Option<Pid>>>,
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

        let environment = Delivered::new("waiting for secrets");
        let main = Arc::new(Mutex::new(None));
        let (delivered, process) = (Arc::clone(&environment), Arc::clone(&main));
        let owner = owner.clone();
        thread::Builder::new()
            .name("secrets".into())
            .spawn(move || {
                deliver(
                    &transport, &delivery, &directory, &owner, &delivered, &process,
                );
            })?;
        Ok(Self { environment, main })
    }

    // Why the application cannot start yet, or `None` once every secret is in
    // place.
    pub(crate) fn pending(&self) -> Option<String> {
        self.environment.pending()
    }

    pub(crate) fn environment(&self) -> BTreeMap<String, String> {
        self.environment.value().unwrap_or_default()
    }

    pub(crate) fn started(&self, main: Pid) {
        *lock(&self.main) = Some(main);
    }
}

fn deliver(
    transport: &Transport,
    delivery: &Delivery,
    directory: &Path,
    owner: &Identity,
    delivered: &Delivered<BTreeMap<String, String>>,
    main: &Mutex<Option<Pid>>,
) {
    // A running process keeps its environment, so only files follow a secret.
    let follows = delivery.files.values().any(SecretBinding::follows);
    let mut known = BTreeMap::new();
    let mut first = true;
    loop {
        let request = SecretsRequest {
            known: known.clone(),
            wait_ms: if first { 0 } else { WAIT_MS },
        };
        let applied = call(transport, PATH, &request).and_then(|reply: SecretValues| {
            let Changes {
                files,
                environment,
                signals,
            } = changes(delivery, &reply, first)?;
            write(&files, directory, owner)?;
            for (selector, value) in &reply.values {
                known.insert(selector.clone(), value.held);
            }
            Ok((environment, signals))
        });
        match applied {
            Ok((environment, signals)) => {
                signal(*lock(main), &signals);
                if first {
                    delivered.deliver(environment);
                    first = false;
                }
            }
            Err(failure) => {
                delivered.failed("secrets", &failure);
                thread::sleep(RETRY_DELAY);
            }
        }

        if !first && !follows {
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
            None if first => return Err(missing(&selector)),
            // A running process keeps its environment.
            Some(_) | None => {}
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
            let _ = kill_process_group(main, signal);
        }
    }
}

#[cfg(test)]
mod tests;
