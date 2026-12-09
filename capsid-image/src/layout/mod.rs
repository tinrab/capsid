use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read, Seek},
    path::{Path, PathBuf},
};

use capsid_core::len_u64;
use capsid_oci_spec::{
    DescriptorSize, Validate,
    image::{
        ANNOTATION_REF_NAME, Descriptor, ImageConfiguration, ImageIndex, ImageManifest, MediaType,
        OciLayout,
    },
    json,
};
use capsid_protocol::{ContentDigest, HashingReader, image::ImageDefaults, read_bounded};
use flate2::read::MultiGzDecoder;
use serde::de::DeserializeOwned;

use crate::{
    Error, INDEX_FILE, ImageLimits, LAYOUT_FILE, MAX_DOCUMENT_BYTES, Result, archive, blob_path,
    defaults::image_defaults,
    error::Limit,
    metadata,
    root::LayerFile,
    selection::{self, Documents, LayerEncoding},
};

const UNPACK_REFERENCE: &str = "capsid";

#[derive(Debug)]
pub struct VerifiedImage {
    pub manifest: ContentDigest,

    pub defaults: ImageDefaults,
    descriptor: Descriptor,
}

pub(crate) struct Layout {
    pub(crate) root: PathBuf,
}

impl Documents for Layout {
    type Error = Error;

    fn read(&self, descriptor: &Descriptor) -> Result<Vec<u8>> {
        let file = self.blob(descriptor, MAX_DOCUMENT_BYTES)?;
        Ok(read_bounded(file, MAX_DOCUMENT_BYTES)?)
    }
}

impl Layout {
    pub(crate) fn open(root: &Path) -> Result<Self> {
        let layout = Self {
            root: fs::canonicalize(root)?,
        };
        let _: OciLayout = layout.json(&layout.root.join(LAYOUT_FILE))?;
        Ok(layout)
    }

    fn open_regular(&self, path: &Path) -> Result<File> {
        let canonical = fs::canonicalize(path)?;
        if !canonical.starts_with(&self.root) || !fs::symlink_metadata(path)?.is_file() {
            return Err(Error::invalid(
                "layout entries must be regular files within the OCI layout",
            ));
        }
        Ok(File::open(canonical)?)
    }

    fn json<T: DeserializeOwned + Validate>(&self, path: &Path) -> Result<T> {
        let bytes = read_bounded(self.open_regular(path)?, MAX_DOCUMENT_BYTES)?;
        Ok(json::from_slice(&bytes)?)
    }

    fn blob(&self, descriptor: &Descriptor, limit: u64) -> Result<File> {
        let digest = selection::check_descriptor(descriptor, limit)?;
        let mut file = self.open_regular(&blob_path(&self.root, &digest))?;
        if file.metadata()?.len() != descriptor.size.get()
            || ContentDigest::read(&mut file)? != digest
        {
            return Err(Error::invalid(format!(
                "blob size or digest mismatch: {digest}"
            )));
        }

        file.rewind()?;
        Ok(file)
    }

    pub(crate) fn roots(&self, reference: Option<&str>) -> Result<Vec<Descriptor>> {
        let index: ImageIndex = self.json(&self.root.join(INDEX_FILE))?;
        let roots: Vec<_> = index
            .manifests
            .into_iter()
            .filter(|descriptor| {
                reference.is_none_or(|reference| {
                    descriptor
                        .annotations
                        .as_ref()
                        .and_then(|annotations| annotations.get(ANNOTATION_REF_NAME))
                        .is_some_and(|name| name == reference)
                })
            })
            .collect();
        if roots.is_empty() {
            return Err(Error::invalid("no matching image reference"));
        }
        Ok(roots)
    }

    fn verify_layers(
        &self,
        manifest: &ImageManifest,
        configuration: &ImageConfiguration,
        limits: &ImageLimits,
    ) -> Result<()> {
        if manifest.layers.len() > limits.layers {
            return Err(Error::Limit(Limit::Layers));
        }

        let mut budget = LayerBudget::default();
        for (layer, diff_id) in manifest.layers.iter().zip(&configuration.rootfs.diff_ids) {
            budget.source = budget
                .source
                .checked_add(layer.size.get())
                .filter(|source| *source <= limits.source_bytes)
                .ok_or(Error::Limit(Limit::SourceBytes))?;
            let file = self.blob(layer, limits.source_bytes)?;
            let decoder: Box<dyn Read> = match LayerEncoding::of(&layer.media_type) {
                Some(LayerEncoding::Tar) => Box::new(file),
                Some(LayerEncoding::Gzip) => Box::new(MultiGzDecoder::new(file)),
                None => return Err(Error::invalid("unsupported layer media type")),
            };
            verify_layer(
                decoder,
                &ContentDigest::try_from(diff_id)?,
                limits,
                &mut budget,
            )?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct LayerBudget {
    source: u64,
    expanded: u64,
    files: u64,
}

impl VerifiedImage {
    pub fn load(root: &Path, reference: Option<&str>, limits: &ImageLimits) -> Result<Self> {
        let layout = Layout::open(root)?;
        let descriptor = selection::select(&layout, &layout.roots(reference)?)?;
        let manifest: ImageManifest = selection::decode(&layout, &descriptor)?;
        let configuration: ImageConfiguration = selection::decode(&layout, &manifest.config)?;
        layout.verify_layers(&manifest, &configuration, limits)?;
        Ok(Self {
            manifest: ContentDigest::try_from(&descriptor.digest)?,
            defaults: image_defaults(&configuration)?,
            descriptor,
        })
    }

    // Opens the verified layer blobs of this image in the layout at `root`,
    // bottom first.
    pub fn layers(&self, root: &Path, limits: &ImageLimits) -> Result<Vec<LayerFile>> {
        let layout = Layout::open(root)?;
        let manifest: ImageManifest = selection::decode(&layout, &self.descriptor)?;
        manifest
            .layers
            .iter()
            .map(|layer| {
                let encoding = LayerEncoding::of(&layer.media_type)
                    .ok_or_else(|| Error::invalid("unsupported layer media type"))?;
                Ok(LayerFile {
                    file: layout.blob(layer, limits.source_bytes)?,
                    encoding,
                })
            })
            .collect()
    }

    pub fn select_for_unpack(&self, root: &Path) -> Result<()> {
        let mut descriptor = self.descriptor.clone();
        if descriptor.media_type == MediaType::DockerManifest {
            descriptor = adapt_docker_manifest(root, &descriptor)?;
        }

        descriptor.annotations = Some(BTreeMap::from([(
            ANNOTATION_REF_NAME.to_owned(),
            UNPACK_REFERENCE.to_owned(),
        )]));
        fs::write(
            root.join(INDEX_FILE),
            json::to_vec(&ImageIndex::new(vec![descriptor]))?,
        )?;
        Ok(())
    }
}

// umoci consumes OCI manifests. Adapt only verified descriptor media types in
// the private builder layout; the source identity stays intact.
fn adapt_docker_manifest(root: &Path, descriptor: &Descriptor) -> Result<Descriptor> {
    let layout = Layout::open(root)?;
    let mut manifest: ImageManifest = selection::decode(&layout, descriptor)?;
    manifest.media_type = Some(MediaType::ImageManifest);
    manifest.config.media_type = MediaType::ImageConfig;
    for layer in &mut manifest.layers {
        if layer.media_type == MediaType::DockerLayerGzip {
            layer.media_type = MediaType::ImageLayerGzip;
        }
    }

    let bytes = json::to_vec(&manifest)?;
    let digest = ContentDigest::of(&bytes);
    fs::write(blob_path(&layout.root, &digest), &bytes)?;
    Ok(Descriptor::new(
        MediaType::ImageManifest,
        digest
            .to_string()
            .parse()
            .map_err(capsid_oci_spec::Error::from)?,
        DescriptorSize::try_from(len_u64(bytes.len())).map_err(capsid_oci_spec::Error::from)?,
    ))
}

fn verify_layer(
    source: impl Read,
    expected: &ContentDigest,
    limits: &ImageLimits,
    budget: &mut LayerBudget,
) -> Result<()> {
    let available = limits.expanded_bytes.saturating_sub(budget.expanded);
    let mut source = HashingReader::new(source.take(available.saturating_add(1)));
    let mut declared = 0u64;
    archive::visit(&mut source, |entry, _body| {
        metadata::validate(entry)?;
        budget.files += 1;
        declared = declared
            .checked_add(entry.size)
            .ok_or(Error::Limit(Limit::ExpandedBytes))?;
        if budget.files > limits.files {
            return Err(Error::Limit(Limit::LayerFiles));
        }

        if declared > available {
            return Err(Error::Limit(Limit::ExpandedBytes));
        }
        Ok(())
    })?;
    io::copy(&mut source, &mut io::sink()).map_err(Error::input)?;
    if source.length() > available {
        return Err(Error::Limit(Limit::ExpandedBytes));
    }

    budget.expanded += source.length();
    if source.digest() != *expected {
        return Err(Error::invalid("uncompressed layer DiffID mismatch"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
