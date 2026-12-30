use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    RegistryReference, Runtime,
    dev::{LOCK, Lock},
    image::steps::StepTarget,
};
use capsid_protocol::ContentDigest;

use crate::{
    dev::{Found, nix},
    image::{
        find, latest, pulled_by,
        steps::{self, Chain, StepOptions},
    },
    output::Output,
};

// Builds the environment's image from the last step that the project or one
// above it has, and returns the image to launch. Steps are shared with the
// projects below, so the team's other instances go on from them.
pub(crate) async fn build(
    client: &Client,
    found: &Found,
    lock: &Lock,
    runtime: Runtime,
    options: StepOptions,
    output: Output,
) -> Result<String> {
    let (reference, pin) = (&lock.image.reference, &lock.image.manifest);
    // An image the project sees under the file's name is used as it is when
    // it is still the one the lock pins; otherwise the base is pulled by the
    // pinned digest, so a tag that moved since the lock pulls nothing new.
    let base = match find(client, reference).await? {
        Some(found) if found.image.id() == pin => reference.clone(),
        // No registry has the project's own image.
        Some(found) if pulled_by(&found, reference).is_none() => {
            return Err(Error::precondition_failed(format!(
                "{reference} is now {}, not the {pin} that {LOCK} pins; run `capsid dev lock`",
                found.image.id()
            )));
        }
        _ => {
            let base = pinned(reference, pin);
            latest(client, &base, output).await?;
            base
        }
    };

    let (source, previous) = match (&lock.nix, lock.closure()) {
        (Some(locked), Some(closure)) => {
            let key = ContentDigest::of(
                serde_json::json!([pin.hex(), closure.hex()])
                    .to_string()
                    .as_bytes(),
            );
            let previous = key.hex().to_owned();
            let layer = if let Some(found) = steps::find(client, &key).await? {
                found
            } else {
                output.progress(format_args!(
                    "build: {} store paths into one layer",
                    locked.paths.len()
                ));
                let stored = nix::store(client, locked, output).await?;
                let step = StepTarget { key, shared: true };
                nix::layer(client, base, step, locked, &stored).await?
            };
            (layer.image.to_string(), previous)
        }
        _ => (base, pin.hex().to_owned()),
    };

    let chain = Chain {
        source,
        previous,
        steps: &found.file.environment.steps,
        directory: &found.root,
        file: &found.path,
        runtime,
        shared: true,
        options,
    };
    Ok(steps::build(client, chain, output).await?.image)
}

// The base by its manifest; a name that is no registry reference stays a
// name.
fn pinned(reference: &str, manifest: &ContentDigest) -> String {
    match reference.parse::<RegistryReference>() {
        Ok(parsed) => format!("{}/{}@{manifest}", parsed.registry(), parsed.repository()),
        Err(_) => reference.to_owned(),
    }
}
