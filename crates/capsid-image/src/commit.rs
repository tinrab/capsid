use capsid_model::image::ObjectSpec;
use capsid_oci_spec::{
    image::{History, ImageConfiguration, MediaType},
    json,
};
use capsid_protocol::ContentDigest;

use crate::{
    Blobs, Result,
    layout::{adapt, descriptor},
    selection,
};

// The process that a new image runs by default: the sandbox's own.
#[derive(Debug, Clone, Copy)]
pub struct Process<'a> {
    pub argv: &'a [String],

    pub working_directory: &'a str,

    pub user: &'a str,

    pub stop_signal: &'a str,
}

// An uncompressed layer that goes on top of an image.
#[derive(Debug, Clone, Copy)]
pub struct Addition<'a> {
    pub layer: &'a ObjectSpec,

    // What made the layer, for the image's history.
    pub created_by: &'a str,

    // Unless the image keeps the process of the one below.
    pub process: Option<Process<'a>>,
}

// Writes the configuration and the manifest of `base` with another layer into
// `output`, and returns the manifest's digest. The environment stays the base's,
// so what a sandbox got at launch, such as a secret, never enters the image.
pub fn extend(
    blobs: &Blobs,
    base: &ContentDigest,
    addition: &Addition<'_>,
    output: &Blobs,
) -> Result<ContentDigest> {
    let (mut manifest, _) = blobs.manifest(base)?;
    let mut configuration: ImageConfiguration = selection::decode(blobs, &manifest.config)?;
    let layer = descriptor(
        MediaType::ImageLayer,
        &addition.layer.digest,
        addition.layer.bytes,
    )?;
    configuration.rootfs.diff_ids.push(layer.digest.clone());
    configuration
        .history
        .get_or_insert_with(Vec::new)
        .push(History {
            created_by: Some(addition.created_by.to_owned()),
            ..History::default()
        });
    configuration.created = None;
    if let Some(process) = &addition.process {
        set_process(&mut configuration, process);
    }

    adapt(&mut manifest);
    manifest.config = output.write(MediaType::ImageConfig, &json::to_vec(&configuration)?)?;
    manifest.layers.push(layer);
    let written = output.write(MediaType::ImageManifest, &json::to_vec(&manifest)?)?;
    Ok(ContentDigest::try_from(&written.digest)?)
}

fn set_process(configuration: &mut ImageConfiguration, process: &Process<'_>) {
    let config = configuration.config.get_or_insert_with(Default::default);
    let entrypoint = config.entrypoint.clone().unwrap_or_default();
    match process.argv.strip_prefix(entrypoint.as_slice()) {
        Some(command) if !entrypoint.is_empty() => config.cmd = Some(command.to_vec()),
        _ => {
            config.entrypoint = None;
            config.cmd = Some(process.argv.to_vec());
        }
    }

    config.working_dir = Some(process.working_directory.to_owned());
    config.user = Some(process.user.to_owned());
    config.stop_signal = Some(process.stop_signal.to_owned());
}
