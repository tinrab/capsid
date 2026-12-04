use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    slice,
};

use capsid_image::{
    MAX_DOCUMENT_BYTES, MAX_INDEX_DEPTH, MAX_INDEX_DESCRIPTORS, MAX_SOURCE_BYTES, platform,
    selection::{self, Document, Documents},
};
use capsid_oci_spec::{
    DescriptorSize,
    image::{Descriptor, ImageIndex, ImageManifest, MediaType, OciLayout},
};
use capsid_protocol::{ContentDigest, Hasher};
use reqwest::header::CONTENT_TYPE;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

use capsid_model::RegistryReference;

use crate::{Error, RegistrySession, Result, transport::check_length};

const MAX_METADATA_BYTES: usize = 8 * 1024 * 1024;

const MAX_METADATA_OBJECTS: usize = 256;

const DIGEST_HEADER: &str = "docker-content-digest";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metadata {
    pub descriptor: Descriptor,

    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "ResolutionWire", into = "ResolutionWire")]
pub struct ResolvedImage {
    reference: RegistryReference,
    root: Descriptor,
    manifest: Descriptor,
    metadata: Vec<Metadata>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionWire {
    reference: RegistryReference,
    root: Descriptor,
    manifest: Descriptor,
    metadata: Vec<Metadata>,
}

struct Collected<'a>(&'a [Metadata]);

impl Documents for Collected<'_> {
    type Error = Error;

    fn read(&self, descriptor: &Descriptor) -> Result<Vec<u8>> {
        let entry = self
            .0
            .iter()
            .find(|entry| entry.descriptor.digest == descriptor.digest)
            .ok_or(Error::Invalid("resolution is missing metadata"))?;
        verify(descriptor, &entry.bytes)?;
        Ok(entry.bytes.clone())
    }
}

impl TryFrom<ResolutionWire> for ResolvedImage {
    type Error = Error;

    fn try_from(value: ResolutionWire) -> Result<Self> {
        check_metadata_budget(&value.metadata)?;
        for entry in &value.metadata {
            verify(&entry.descriptor, &entry.bytes)?;
        }

        if value
            .reference
            .digest()
            .is_some_and(|digest| digest != value.root.digest.as_str())
        {
            return Err(Error::Integrity);
        }

        let collected = Collected(&value.metadata);
        let manifest = selection::select(&collected, slice::from_ref(&value.root))?;
        if manifest != value.manifest {
            return Err(Error::Integrity);
        }

        let image: ImageManifest = selection::decode(&collected, &manifest)?;
        check_source_budget(&value.metadata, &image)?;
        Ok(Self {
            reference: value.reference,
            root: value.root,
            manifest,
            metadata: value.metadata,
        })
    }
}

impl From<ResolvedImage> for ResolutionWire {
    fn from(value: ResolvedImage) -> Self {
        Self {
            reference: value.reference,
            root: value.root,
            manifest: value.manifest,
            metadata: value.metadata,
        }
    }
}

impl ResolvedImage {
    pub fn reference(&self) -> &RegistryReference {
        &self.reference
    }

    pub fn root(&self) -> &Descriptor {
        &self.root
    }

    pub fn manifest(&self) -> &Descriptor {
        &self.manifest
    }

    pub fn metadata(&self) -> &[Metadata] {
        &self.metadata
    }

    pub fn layers(&self) -> Result<Vec<Descriptor>> {
        let manifest: ImageManifest =
            selection::decode(&Collected(&self.metadata), &self.manifest)?;
        Ok(manifest.layers)
    }
}

impl RegistrySession {
    pub async fn resolve(&mut self) -> Result<ResolvedImage> {
        let root = self.fetch_root().await?;
        let descriptor = root.descriptor.clone();
        let mut metadata = vec![root];
        self.collect(&descriptor, &mut metadata).await?;
        let manifest = selection::select(&Collected(&metadata), slice::from_ref(&descriptor))?;
        ResolutionWire {
            reference: self.reference.clone(),
            root: descriptor,
            manifest,
            metadata,
        }
        .try_into()
    }

    async fn fetch_root(&mut self) -> Result<Metadata> {
        let selector = self.reference.selector().to_owned();
        let response = self.get("manifests", &selector).await?;
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        let header_type = header(CONTENT_TYPE.as_str())
            .map(|value| value.split(';').next().unwrap_or("").trim().to_owned());
        let header_digest = header(DIGEST_HEADER).filter(|value| !value.is_empty());
        let bytes = self.bytes(response, MAX_DOCUMENT_BYTES).await?;
        let digest = ContentDigest::of(&bytes).to_string();
        if self
            .reference
            .digest()
            .is_some_and(|expected| expected != digest)
            || header_digest.is_some_and(|expected| expected != digest)
        {
            return Err(Error::Integrity);
        }

        let document: serde_json::Value = serde_json::from_slice(&bytes)?;
        let media = document
            .get("mediaType")
            .and_then(|value| value.as_str())
            .or(header_type.as_deref())
            .ok_or(Error::Invalid("manifest has no media type"))?
            .parse::<MediaType>()?;
        if Document::of(&media).is_none() {
            return Err(Error::Invalid("unsupported registry manifest media type"));
        }

        let descriptor = Descriptor::new(
            media,
            digest.parse()?,
            DescriptorSize::try_from(bytes.len() as u64)?,
        );
        Ok(Metadata { descriptor, bytes })
    }

    async fn collect(&mut self, root: &Descriptor, metadata: &mut Vec<Metadata>) -> Result<()> {
        let mut pending = vec![(root.clone(), 0)];
        let mut remaining = MAX_INDEX_DESCRIPTORS;
        while let Some((descriptor, depth)) = pending.pop() {
            if remaining == 0 || depth > MAX_INDEX_DEPTH {
                return Err(Error::Limit("the index depth or descriptor budget"));
            }

            remaining -= 1;
            if !platform::descriptor_matches(&descriptor) {
                continue;
            }

            self.fetch_missing("manifests", &descriptor, metadata)
                .await?;
            match Document::of(&descriptor.media_type) {
                Some(Document::Index) => {
                    let index: ImageIndex = selection::decode(&Collected(metadata), &descriptor)?;
                    selection::check_index(&index, &descriptor, remaining)?;
                    pending.extend(
                        index
                            .manifests
                            .into_iter()
                            .rev()
                            .map(|child| (child, depth + 1)),
                    );
                }
                Some(Document::Manifest) => {
                    let manifest: ImageManifest =
                        selection::decode(&Collected(metadata), &descriptor)?;
                    selection::check_manifest(&manifest, &descriptor)?;
                    self.fetch_missing("blobs", &manifest.config, metadata)
                        .await?;
                }
                None => return Err(Error::Invalid("unsupported nested manifest media type")),
            }

            check_metadata_budget(metadata)?;
        }
        Ok(())
    }

    async fn fetch_missing(
        &mut self,
        kind: &str,
        descriptor: &Descriptor,
        metadata: &mut Vec<Metadata>,
    ) -> Result<()> {
        if metadata
            .iter()
            .all(|entry| entry.descriptor.digest != descriptor.digest)
        {
            metadata.push(self.metadata(kind, descriptor).await?);
        }
        Ok(())
    }

    async fn metadata(&mut self, kind: &str, descriptor: &Descriptor) -> Result<Metadata> {
        selection::check_descriptor(descriptor, MAX_DOCUMENT_BYTES)?;
        let response = self.get(kind, descriptor.digest.as_ref()).await?;
        let bytes = self.bytes(response, descriptor.size.get()).await?;
        verify(descriptor, &bytes)?;
        Ok(Metadata {
            descriptor: descriptor.clone(),
            bytes,
        })
    }

    pub async fn download(&mut self, descriptor: &Descriptor, path: &Path) -> Result<()> {
        let expected = selection::check_descriptor(descriptor, MAX_SOURCE_BYTES)?;
        let response = self.get("blobs", descriptor.digest.as_ref()).await?;
        check_length(&response, descriptor.size.get())?;
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .await?;
        let mut partial = Partial(Some(path.to_owned()));
        let mut stream = response.bytes_stream();
        let mut hasher = Hasher::default();
        while let Some(chunk) = self.next_chunk(&mut stream).await? {
            hasher.update(&chunk);
            if hasher.length() > descriptor.size.get() {
                return Err(Error::Integrity);
            }

            tokio::time::timeout_at(self.deadline, file.write_all(&chunk))
                .await
                .map_err(|_| Error::Timeout)??;
        }

        if hasher.length() != descriptor.size.get() || hasher.digest() != expected {
            return Err(Error::Integrity);
        }

        tokio::time::timeout_at(self.deadline, file.sync_all())
            .await
            .map_err(|_| Error::Timeout)??;
        partial.0 = None;
        Ok(())
    }

    pub async fn fetch_layout(&mut self, image: &ResolvedImage, root: &Path) -> Result<()> {
        if &self.reference != image.reference() {
            return Err(Error::Invalid(
                "resolution belongs to a different reference",
            ));
        }

        tokio::fs::create_dir(root).await?;
        let blobs = root.join("blobs/sha256");
        tokio::fs::create_dir_all(&blobs).await?;
        let mut written = HashSet::new();
        for metadata in &image.metadata {
            let digest = ContentDigest::try_from(&metadata.descriptor.digest)?;
            if written.insert(digest.clone()) {
                tokio::fs::write(blobs.join(digest.hex()), &metadata.bytes).await?;
            }
        }

        for layer in image.layers()? {
            let digest = ContentDigest::try_from(&layer.digest)?;
            if written.insert(digest.clone()) {
                self.download(&layer, &blobs.join(digest.hex())).await?;
            }
        }

        let layout =
            capsid_oci_spec::json::to_vec(&OciLayout::new()).map_err(capsid_image::Error::from)?;
        tokio::fs::write(root.join("oci-layout"), layout).await?;
        let index = capsid_oci_spec::json::to_vec(&ImageIndex::new(vec![image.manifest.clone()]))
            .map_err(capsid_image::Error::from)?;
        tokio::fs::write(root.join("index.json"), index).await?;
        Ok(())
    }
}

struct Partial(Option<PathBuf>);

impl Drop for Partial {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn verify(descriptor: &Descriptor, bytes: &[u8]) -> Result<()> {
    let digest = selection::check_descriptor(descriptor, MAX_DOCUMENT_BYTES)?;
    if bytes.len() as u64 != descriptor.size.get() || ContentDigest::of(bytes) != digest {
        return Err(Error::Integrity);
    }
    Ok(())
}

fn check_metadata_budget(metadata: &[Metadata]) -> Result<()> {
    let bytes: usize = metadata.iter().map(|entry| entry.bytes.len()).sum();
    if bytes > MAX_METADATA_BYTES || metadata.len() > MAX_METADATA_OBJECTS {
        return Err(Error::Limit("the metadata collection limit"));
    }
    Ok(())
}

fn check_source_budget(metadata: &[Metadata], image: &ImageManifest) -> Result<()> {
    let mut sizes = HashMap::new();
    let mut total = 0_u64;
    let descriptors = metadata
        .iter()
        .map(|entry| &entry.descriptor)
        .chain(&image.layers);
    for descriptor in descriptors {
        let size = descriptor.size.get();
        match sizes.insert(descriptor.digest.as_str(), size) {
            Some(old) if old != size => return Err(Error::Integrity),
            Some(_) => {}
            None => {
                total = total
                    .checked_add(size)
                    .filter(|total| *total <= MAX_SOURCE_BYTES)
                    .ok_or(Error::Limit("the image source byte limit"))?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
