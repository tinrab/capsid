use std::{fs, iter, path::Path};

use capsid_core::len_u64;
use capsid_oci_spec::{
    DescriptorSize, Digest,
    image::{Descriptor, History, ImageConfiguration, ImageManifest, MediaType},
    json,
};
use capsid_protocol::ContentDigest;

use crate::{Error, Result, blob_path, layout::Layout, layout_files, selection};

const HISTORY: &str = "capsid commit";

// An uncompressed layer file and its SHA-256, which is both its digest and
// its diff ID.
pub struct Layer<'a> {
    pub path: &'a Path,

    pub digest: &'a ContentDigest,

    pub bytes: u64,
}

// The process the committed image runs by default: the sandbox's own.
pub struct Process<'a> {
    pub argv: &'a [String],

    pub working_directory: &'a str,

    pub user: &'a str,

    pub stop_signal: String,
}

// Adds `layer` on top of the image `manifest` names in the OCI layout at
// `root`, with `process`, if any, as its defaults, and leaves the layout
// naming only the new image. The environment stays the base image's, so
// values a sandbox got at launch, such as secrets, never enter the image.
// Returns the new manifest's digest.
pub fn extend(
    root: &Path,
    reference: Option<&str>,
    manifest: &ContentDigest,
    layer: &Layer<'_>,
    process: Option<&Process<'_>>,
) -> Result<ContentDigest> {
    let layout = Layout::open(root)?;
    let descriptor = selected(&layout, reference, manifest)?;
    let mut base: ImageManifest = selection::decode(&layout, &descriptor)?;
    let mut configuration: ImageConfiguration = selection::decode(&layout, &base.config)?;
    let diff_id = oci_digest(layer.digest)?;

    fs::rename(layer.path, blob_path(&layout.root, layer.digest))?;
    configuration.rootfs.diff_ids.push(diff_id.clone());
    configuration
        .history
        .get_or_insert_with(Vec::new)
        .push(History {
            created_by: Some(HISTORY.to_owned()),
            ..History::default()
        });
    configuration.created = None;
    if let Some(process) = process {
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
        config.stop_signal = Some(process.stop_signal.clone());
    }

    let configuration = write_blob(&layout.root, &json::to_vec(&configuration)?)?;
    base.media_type = Some(MediaType::ImageManifest);
    base.config = Descriptor::new(MediaType::ImageConfig, configuration.0, configuration.1);
    for existing in &mut base.layers {
        if existing.media_type == MediaType::DockerLayerGzip {
            existing.media_type = MediaType::ImageLayerGzip;
        }
    }

    base.layers.push(Descriptor::new(
        MediaType::ImageLayer,
        diff_id,
        size(layer.bytes)?,
    ));

    let (digest, size) = write_blob(&layout.root, &json::to_vec(&base)?)?;
    let committed = ContentDigest::try_from(&digest)?;
    for (name, bytes) in layout_files(Descriptor::new(MediaType::ImageManifest, digest, size))? {
        fs::write(layout.root.join(name), bytes)?;
    }
    Ok(committed)
}

// The manifest an image is pushed as, and the blobs it names: its
// configuration and layers.
pub struct Published {
    pub manifest: Vec<u8>,

    pub media_type: MediaType,

    pub blobs: Vec<(ContentDigest, u64)>,
}

// Selects the image `manifest` names in the OCI layout at `root`, as
// `extend` does, for a push.
pub fn published(
    root: &Path,
    reference: Option<&str>,
    manifest: &ContentDigest,
) -> Result<Published> {
    let layout = Layout::open(root)?;
    let descriptor = selected(&layout, reference, manifest)?;
    let bytes = fs::read(blob_path(&layout.root, manifest))?;
    let decoded: ImageManifest = selection::decode(&layout, &descriptor)?;
    let mut blobs = Vec::new();
    for blob in iter::once(&decoded.config).chain(&decoded.layers) {
        blobs.push((ContentDigest::try_from(&blob.digest)?, blob.size.get()));
    }
    Ok(Published {
        manifest: bytes,
        media_type: descriptor.media_type,
        blobs,
    })
}

// The manifest the layout selects for `reference`, which must still be the
// one the image was prepared from.
fn selected(
    layout: &Layout,
    reference: Option<&str>,
    manifest: &ContentDigest,
) -> Result<Descriptor> {
    let descriptor = selection::select(layout, &layout.roots(reference)?)?;
    if ContentDigest::try_from(&descriptor.digest)? != *manifest {
        return Err(Error::invalid(
            "the source archive no longer selects the image's manifest",
        ));
    }

    Ok(descriptor)
}

fn write_blob(root: &Path, bytes: &[u8]) -> Result<(Digest, DescriptorSize)> {
    let digest = ContentDigest::of(bytes);
    fs::write(blob_path(root, &digest), bytes)?;
    Ok((oci_digest(&digest)?, size(len_u64(bytes.len()))?))
}

fn oci_digest(digest: &ContentDigest) -> Result<Digest> {
    Ok(digest
        .to_string()
        .parse::<Digest>()
        .map_err(capsid_oci_spec::Error::from)?)
}

fn size(bytes: u64) -> Result<DescriptorSize> {
    Ok(DescriptorSize::try_from(bytes).map_err(capsid_oci_spec::Error::from)?)
}
