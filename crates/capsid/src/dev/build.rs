use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    IMAGE_ALIAS, RegistryReference, Runtime,
    api::route,
    dev::{LOCK, Lock},
    image::{CatalogEntry, ImageInspection, ShareRequest, steps::step_image},
    project::Share,
};
use capsid_protocol::ContentDigest;

use crate::{
    dev::{Found, nix},
    image::steps::{self, Chain, pulled, ready},
    output::Output,
};

// Builds the environment's image for `runtime` unless the project or one
// above it has it, and returns its name. Each image it commits is shared with
// the projects below, so the team's other instances reuse it.
pub(crate) async fn build(
    client: &Client,
    found: &Found,
    lock: &Lock,
    runtime: Runtime,
    output: Output,
) -> Result<String> {
    let catalog: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
    let (reference, pin) = (&lock.image.reference, &lock.image.manifest);
    // An image the project sees under the file's name is used as it is when
    // it is still the one the lock pins; otherwise the base is pulled by the
    // pinned digest, so a tag that moved since the lock pulls nothing new.
    let base = match ready(&catalog, reference, runtime) {
        Some(manifest) if manifest == *pin => reference.clone(),
        // No registry has the project's own image.
        Some(manifest) if IMAGE_ALIAS.validate(reference).is_ok() => {
            return Err(Error::precondition_failed(format!(
                "{reference} is now {manifest}, not the {pin} that {LOCK} pins; run `capsid dev lock`"
            )));
        }
        _ => {
            let base = pinned(reference, pin);
            pulled(client, &base, runtime, output).await?;
            base
        }
    };

    let mut committed = Vec::new();
    let (source, previous) = match (&lock.nix, lock.closure()) {
        (Some(locked), Some(closure)) => {
            let key = ContentDigest::of(
                serde_json::json!([pin.hex(), closure.hex()])
                    .to_string()
                    .as_bytes(),
            );
            let image = step_image(&key);
            let catalog: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
            if ready(&catalog, &image, runtime).is_none() {
                output.progress(format_args!(
                    "build: {} store paths into one layer",
                    locked.paths.len()
                ));
                let stored = nix::store(client, locked, output).await?;
                let request = nix::LayerRequest {
                    base: &base,
                    image: &image,
                    runtime,
                    nix: locked,
                    stored: &stored,
                };
                nix::layer(client, request, output).await?;
                committed.push(image.clone());
            }
            (image, key.hex().to_owned())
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
    };
    let built = steps::build(client, chain, output).await?;
    committed.extend(built.committed);
    for image in committed {
        let request = ShareRequest {
            name: image,
            share: Share::Subtree,
        };
        let _: ImageInspection = client.post(route::IMAGE_SHARES, &request).await?;
    }
    Ok(built.image)
}

// The base by its manifest; a name that is no registry reference stays a
// name.
fn pinned(reference: &str, manifest: &ContentDigest) -> String {
    match reference.parse::<RegistryReference>() {
        Ok(parsed) => format!("{}/{}@{manifest}", parsed.registry(), parsed.repository()),
        Err(_) => reference.to_owned(),
    }
}
