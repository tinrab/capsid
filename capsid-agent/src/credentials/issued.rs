use std::{collections::BTreeMap, path::Path, sync::Arc, thread};

use capsid_guest::{Error, Result, transport::Transport};
use capsid_protocol::secrets::{
    CredentialBinding, CredentialValues, CredentialsRequest, Part,
    credentials::{DIRECTORY, PATH},
};

use crate::{
    credentials::{
        Delivered, RETRY_DELAY, WAIT_MS, call, guest_directory, open_directory, prepare, replace,
    },
    identity::Identity,
};

// Writes the credentials issuers create for this attempt, once the host has
// issued all of them. Each is written once: a credential lives as long as
// the attempt.
pub(crate) struct Issued {
    // The variables the credentials set, once every one is written.
    environment: Arc<Delivered<BTreeMap<String, String>>>,
}

impl Issued {
    pub(crate) fn start(
        transport: Transport,
        bindings: BTreeMap<String, CredentialBinding>,
        owner: &Identity,
    ) -> Result<Self> {
        let directory = guest_directory(DIRECTORY);
        prepare(&directory, owner)?;
        let environment = Delivered::new("waiting for credentials");
        let shared = Arc::clone(&environment);
        let owner = owner.clone();
        thread::Builder::new()
            .name("credentials".into())
            .spawn(move || deliver(&transport, &bindings, &directory, &owner, &shared))?;
        Ok(Self { environment })
    }

    // Why the application cannot start yet, or `None` once every credential
    // is in place.
    pub(crate) fn pending(&self) -> Option<String> {
        self.environment.pending()
    }

    pub(crate) fn environment(&self) -> BTreeMap<String, String> {
        self.environment.value().unwrap_or_default()
    }
}

fn deliver(
    transport: &Transport,
    bindings: &BTreeMap<String, CredentialBinding>,
    directory: &Path,
    owner: &Identity,
    delivered: &Delivered<BTreeMap<String, String>>,
) {
    let request = CredentialsRequest { wait_ms: WAIT_MS };
    loop {
        let reply = call(transport, PATH, &request)
            .and_then(|reply: CredentialValues| apply(bindings, &reply, directory, owner));
        match reply {
            Ok(Outcome::Written(environment)) => {
                delivered.deliver(environment);
                return;
            }
            // The host held the call as long as it would; ask again.
            Ok(Outcome::Waiting(waiting)) => delivered.wait(waiting),
            Err(failure) => {
                delivered.failed("credentials", &failure);
                thread::sleep(RETRY_DELAY);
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
        for &part in Part::ALL {
            replace(&handle, part.as_str(), value.part(part).as_bytes(), owner)?;
        }

        for (variable, part) in &binding.environment {
            environment.insert(variable.clone(), value.part(*part).to_owned());
        }
    }
    Ok(Outcome::Written(environment))
}
