use std::{
    collections::BTreeMap,
    fs::{self, File},
    iter,
    path::Path,
};

use capsid_oci_spec::{
    DescriptorSize, Error as SpecError, Validate,
    image::{ANNOTATION_REF_NAME, Descriptor, ImageIndex, ImageManifest, MediaType, OciLayout},
    json,
};
use capsid_protocol::{ContentDigest, read_bounded};
use serde::de::DeserializeOwned;

use crate::{Blobs, Error, MAX_DOCUMENT_BYTES, Result, selection};

pub(crate) const LAYOUT_FILE: &str = "oci-layout";

pub(crate) const INDEX_FILE: &str = "index.json";

pub(crate) const BLOBS_DIR: &str = "blobs/sha256";

pub fn descriptor(media: MediaType, digest: &ContentDigest, bytes: u64) -> Result<Descriptor> {
    Ok(Descriptor::new(
        media,
        digest.to_string().parse().map_err(SpecError::from)?,
        DescriptorSize::try_from(bytes).map_err(SpecError::from)?,
    ))
}

// Gives a layer that a Docker manifest names the media type of the same bytes
// in an OCI one.
pub(crate) fn adapt_layer(layer: &mut Descriptor) {
    if layer.media_type == MediaType::DockerLayerGzip {
        layer.media_type = MediaType::ImageLayerGzip;
    }
}

// The two documents beside `BLOBS_DIR` that make a directory an OCI layout
// naming one manifest, as file names and contents.
pub(crate) fn layout_files(manifest: Descriptor) -> Result<[(&'static str, Vec<u8>); 2]> {
    Ok([
        (INDEX_FILE, json::to_vec(&ImageIndex::new(vec![manifest]))?),
        (LAYOUT_FILE, json::to_vec(&OciLayout::new())?),
    ])
}

fn document<T: DeserializeOwned + Validate>(path: &Path) -> Result<T> {
    let bytes = read_bounded(File::open(path)?, MAX_DOCUMENT_BYTES)?;
    Ok(json::from_slice(&bytes)?)
}

// The manifest that an unpacked OCI layout has for this platform, under
// `reference` if one is given.
pub fn select_from_layout(root: &Path, reference: Option<&str>) -> Result<ContentDigest> {
    let _: OciLayout = document(&root.join(LAYOUT_FILE))?;
    let index: ImageIndex = document(&root.join(INDEX_FILE))?;
    let named = |descriptor: &Descriptor| {
        reference.is_none_or(|reference| {
            descriptor
                .annotations
                .as_ref()
                .and_then(|annotations| annotations.get(ANNOTATION_REF_NAME))
                .is_some_and(|name| name == reference)
        })
    };
    let roots: Vec<_> = index.manifests.into_iter().filter(named).collect();
    if roots.is_empty() {
        return Err(Error::invalid("no matching image reference"));
    }

    let selected = selection::select(&Blobs::of_layout(root), &roots)?;
    Ok(ContentDigest::try_from(&selected.digest)?)
}

// Lays a checked image out in `root`, named `reference`, for umoci. The blobs
// are links. umoci reads only OCI media types, so an image of Docker's gets
// another manifest there, for the same layers.
pub fn write_layout(blobs: &Blobs, id: &ContentDigest, root: &Path, reference: &str) -> Result<()> {
    let (mut manifest, mut selected) = blobs.manifest(id)?;
    let layout = Blobs::of_layout(root);
    fs::create_dir_all(layout.directory())?;
    let named = iter::once(&manifest.config).chain(&manifest.layers);
    for descriptor in named.chain(iter::once(&selected)) {
        let digest = ContentDigest::try_from(&descriptor.digest)?;
        // An image may name the same layer twice.
        if !layout.path(&digest).try_exists()? {
            fs::hard_link(blobs.path(&digest), layout.path(&digest))?;
        }
    }

    if selected.media_type == MediaType::DockerManifest {
        adapt(&mut manifest);
        selected = layout.write(MediaType::ImageManifest, &json::to_vec(&manifest)?)?;
    }

    selected.annotations = Some(BTreeMap::from([(
        ANNOTATION_REF_NAME.to_owned(),
        reference.to_owned(),
    )]));
    for (name, bytes) in layout_files(selected)? {
        fs::write(root.join(name), bytes)?;
    }
    Ok(())
}

// Turns Docker's manifest into an OCI one that names the same blobs.
pub(crate) fn adapt(manifest: &mut ImageManifest) {
    manifest.media_type = Some(MediaType::ImageManifest);
    manifest.config.media_type = MediaType::ImageConfig;
    manifest.layers.iter_mut().for_each(adapt_layer);
}
