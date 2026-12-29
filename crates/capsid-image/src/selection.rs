use capsid_oci_spec::{
    Validate,
    image::{Descriptor, ImageConfiguration, ImageIndex, ImageManifest, MediaType},
    json,
};
use capsid_protocol::ContentDigest;
use serde::de::DeserializeOwned;

use crate::{
    Error, MAX_DOCUMENT_BYTES, MAX_INDEX_DEPTH, MAX_INDEX_DESCRIPTORS, MAX_SOURCE_BYTES, Result,
    artifact::ArtifactKind, error::Limit, limits::MAX_LAYERS, platform,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Document {
    Index,

    Manifest,
}

impl Document {
    pub fn of(media: &MediaType) -> Option<Self> {
        match media {
            MediaType::ImageIndex | MediaType::DockerManifestList => Some(Self::Index),
            MediaType::ImageManifest | MediaType::DockerManifest => Some(Self::Manifest),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LayerEncoding {
    Tar,

    Gzip,

    Zstd,
}

impl LayerEncoding {
    pub fn of(media: &MediaType) -> Option<Self> {
        match media {
            MediaType::ImageLayer => Some(Self::Tar),
            MediaType::ImageLayerGzip | MediaType::DockerLayerGzip => Some(Self::Gzip),
            MediaType::ImageLayerZstd => Some(Self::Zstd),
            _ => None,
        }
    }
}

pub(crate) fn is_configuration(media: &MediaType) -> bool {
    matches!(
        media,
        MediaType::ImageConfig | MediaType::DockerContainerConfig
    )
}

pub trait Documents {
    type Error: From<Error>;

    fn read(&self, descriptor: &Descriptor) -> Result<Vec<u8>, Self::Error>;
}

pub fn decode<D: Documents, T: DeserializeOwned + Validate>(
    documents: &D,
    descriptor: &Descriptor,
) -> Result<T, D::Error> {
    let bytes = documents.read(descriptor)?;
    Ok(json::from_slice(&bytes).map_err(Error::from)?)
}

pub fn check_descriptor(descriptor: &Descriptor, max: u64) -> Result<ContentDigest> {
    let digest = ContentDigest::try_from(&descriptor.digest)?;
    if descriptor.size.get() > max {
        return Err(Error::Limit(Limit::DescriptorBytes));
    }

    if descriptor
        .urls
        .as_ref()
        .is_some_and(|urls| !urls.is_empty())
    {
        return Err(Error::invalid("external descriptor URLs are unsupported"));
    }
    Ok(digest)
}

pub fn check_index(index: &ImageIndex, descriptor: &Descriptor, remaining: usize) -> Result<()> {
    if index
        .media_type
        .as_ref()
        .is_some_and(|media| media != &descriptor.media_type)
    {
        return Err(Error::invalid(
            "image index media type differs from its descriptor",
        ));
    }

    if index.manifests.len() > remaining {
        return Err(Error::Limit(Limit::IndexDescriptors));
    }
    Ok(())
}

pub fn check_manifest(manifest: &ImageManifest, descriptor: &Descriptor) -> Result<()> {
    if manifest
        .media_type
        .as_ref()
        .is_some_and(|media| media != &descriptor.media_type)
    {
        return Err(Error::invalid(
            "image manifest media type differs from its descriptor",
        ));
    }

    if manifest.layers.len() > MAX_LAYERS {
        return Err(Error::Limit(Limit::Layers));
    }

    if let Some(artifact) = &manifest.artifact_type {
        return Err(Error::invalid(match ArtifactKind::of(artifact) {
            Some(kind) => format!(
                "the reference is a Capsid artifact, not an image; use {}",
                kind.command()
            ),
            None => "artifact manifests are not application images".to_owned(),
        }));
    }

    if !is_configuration(&manifest.config.media_type) {
        return Err(Error::invalid("unsupported image configuration media type"));
    }

    check_descriptor(&manifest.config, MAX_DOCUMENT_BYTES)?;
    let mut total = manifest.config.size.get();
    for layer in &manifest.layers {
        check_descriptor(layer, MAX_SOURCE_BYTES)?;
        if LayerEncoding::of(&layer.media_type).is_none() {
            return Err(Error::invalid(
                "unsupported layer media type; supported encodings are tar, gzip, and zstd",
            ));
        }

        total = total
            .checked_add(layer.size.get())
            .ok_or(Error::Limit(Limit::SourceBytes))?;
    }

    if total > MAX_SOURCE_BYTES {
        return Err(Error::Limit(Limit::SourceBytes));
    }
    Ok(())
}

pub(crate) fn check_configuration(
    configuration: &ImageConfiguration,
    manifest: &ImageManifest,
) -> Result<()> {
    if configuration.rootfs.kind != "layers"
        || configuration.rootfs.diff_ids.len() != manifest.layers.len()
    {
        return Err(Error::invalid(
            "unsupported rootfs type or inconsistent layer count",
        ));
    }

    for diff_id in &configuration.rootfs.diff_ids {
        ContentDigest::try_from(diff_id)?;
    }
    Ok(())
}

pub fn select<D: Documents>(documents: &D, roots: &[Descriptor]) -> Result<Descriptor, D::Error> {
    let mut pending: Vec<_> = roots.iter().rev().map(|root| (root.clone(), 0)).collect();
    let mut remaining = MAX_INDEX_DESCRIPTORS;
    let mut candidates = Vec::new();
    while let Some((descriptor, depth)) = pending.pop() {
        if remaining == 0 || depth > MAX_INDEX_DEPTH {
            return Err(Error::Limit(Limit::IndexDepth).into());
        }

        remaining -= 1;
        if !platform::descriptor_matches(&descriptor) {
            continue;
        }

        match Document::of(&descriptor.media_type) {
            Some(Document::Index) => {
                let index: ImageIndex = decode(documents, &descriptor)?;
                check_index(&index, &descriptor, remaining)?;
                pending.extend(
                    index
                        .manifests
                        .into_iter()
                        .rev()
                        .map(|child| (child, depth + 1)),
                );
            }
            Some(Document::Manifest) => {
                let manifest: ImageManifest = decode(documents, &descriptor)?;
                check_manifest(&manifest, &descriptor)?;
                let configuration: ImageConfiguration = decode(documents, &manifest.config)?;
                if platform::configuration_matches(&configuration) {
                    check_configuration(&configuration, &manifest)?;
                    candidates.push(descriptor);
                }
            }
            None => {
                return Err(Error::invalid(
                    "descriptor is not a supported container image or index",
                )
                .into());
            }
        }
    }

    match <[Descriptor; 1]>::try_from(candidates) {
        Ok([selected]) => Ok(selected),
        Err(candidates) if candidates.is_empty() => {
            Err(Error::unsupported("image has no Linux amd64 variant").into())
        }
        Err(_) => {
            Err(Error::invalid("ambiguous image selection; specify one image reference").into())
        }
    }
}
