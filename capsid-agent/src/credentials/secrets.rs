use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::{
    Signal,
    secrets::{
        DIRECTORY, Delivery, OnChange, PATH, SecretBinding, SecretValues, SecretsRequest,
        validate_environment_value,
    },
};
use nix::{sys::signal::killpg, unistd::Pid};

use crate::{
    credentials::{RETRY, call, guest_directory, open_directory, prepare, replace},
    identity::Identity,
};

// How long the host may hold a call until a followed secret changes; it
// holds it for at most its own limit.
const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct State {
    // The values bound to environment variables, once every secret has been
    // delivered.
    environment: Option<BTreeMap<String, String>>,
    error: Option<String>,
    // The main process, which a signal reaction reaches.
    main: Option<Pid>,
}

// Writes the attempt's secret files and keeps them at the newest revision of
// each secret they follow, for as long as the guest runs.
pub(crate) struct Secrets(Arc<Mutex<State>>);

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

        let state = Arc::new(Mutex::new(State::default()));
        let shared = Arc::clone(&state);
        let owner = owner.clone();
        thread::spawn(move || deliver(&transport, &delivery, &directory, &owner, &shared));
        Ok(Self(state))
    }

    // Why the application cannot start yet, or `None` once every secret is in
    // place.
    pub(crate) fn pending(&self) -> Option<String> {
        let state = capsid_guest::lock(&self.0);
        state.environment.is_none().then(|| {
            state
                .error
                .clone()
                .unwrap_or_else(|| "waiting for secrets".to_owned())
        })
    }

    pub(crate) fn environment(&self) -> BTreeMap<String, String> {
        capsid_guest::lock(&self.0)
            .environment
            .clone()
            .unwrap_or_default()
    }

    pub(crate) fn started(&self, main: Pid) {
        capsid_guest::lock(&self.0).main = Some(main);
    }
}

fn deliver(
    transport: &Transport,
    delivery: &Delivery,
    directory: &Path,
    owner: &Identity,
    state: &Mutex<State>,
) {
    let follows = delivery.bindings().any(SecretBinding::follows);
    let mut known = BTreeMap::new();
    let mut delivered = false;
    loop {
        let request = SecretsRequest {
            known: known.clone(),
            wait_ms: if delivered {
                u64::try_from(WAIT.as_millis()).unwrap_or(u64::MAX)
            } else {
                0
            },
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
                let mut state = capsid_guest::lock(state);
                state.error = None;
                if delivered {
                    signal(state.main, &signals);
                } else {
                    state.environment = Some(environment);
                    delivered = true;
                }
            }
            Err(failure) => {
                let message = format!("secrets: {}", capsid_guest::diagnostic(&failure));
                eprintln!("{message}");
                capsid_guest::lock(state).error = Some(message);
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
pub(crate) struct Changes<'a> {
    pub files: Vec<(&'a str, &'a [u8])>,
    pub environment: BTreeMap<String, String>,
    pub signals: Vec<Signal>,
}

pub(crate) fn changes<'a>(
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
                validate_environment_value(&value.value)
                    .map_err(|error| context(&selector, error))?;
                let text = String::from_utf8(value.value.clone())
                    .map_err(|error| context(&selector, error))?;
                changes.environment.insert(name.clone(), text);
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

fn context(selector: &str, error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Context {
        message: format!("secret {selector}").into(),
        source: Box::new(error),
    }
}

fn missing(selector: &str) -> Error {
    Error::Rejected(format!("the host did not deliver secret {selector}"))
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
        if let Ok(signal) = nix::sys::signal::Signal::try_from(signal.number()) {
            let _ = killpg(main, signal);
        }
    }
}
