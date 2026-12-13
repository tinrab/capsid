use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, SeekFrom},
    path::Path,
    slice,
};

use capsid_core::len_u64;
use capsid_image::{
    BLOBS_DIR, Limit, MAX_DOCUMENT_BYTES, MAX_INDEX_DEPTH, MAX_INDEX_DESCRIPTORS, MAX_SOURCE_BYTES,
    descriptor_matches, layout_files,
    selection::{self, Document, Documents},
};
use capsid_model::RegistryReference;
use capsid_oci_spec::{
    DescriptorSize,
    image::{Descriptor, ImageIndex, ImageManifest, MediaType},
};
use capsid_protocol::ContentDigest;
use reqwest::{
    StatusCode,
    header::{CONTENT_RANGE, CONTENT_TYPE},
};
use serde::{Deserialize, Serialize};
use tokio::{
    fs::{self, File as AsyncFile, OpenOptions},
    io::{AsyncSeekExt, AsyncWriteExt},
    task,
};

use crate::{
    Error, RegistrySession, Result,
    transport::{Endpoint, MAX_RETRIES, RETRY_BACKOFF, check_length},
};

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
            .ok_or_else(|| Error::invalid("resolution is missing metadata"))?;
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
            return Err(Error::integrity());
        }

        let collected = Collected(&value.metadata);
        let manifest = selection::select(&collected, slice::from_ref(&value.root))?;
        if manifest != value.manifest {
            return Err(Error::integrity());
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
        self.begin(0);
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

    pub(crate) async fn fetch_root(&mut self) -> Result<Metadata> {
        let selector = self.reference.selector().to_owned();
        let response = self.get(Endpoint::Manifests, &selector, 0).await?;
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
            return Err(Error::integrity());
        }

        let document: serde_json::Value = serde_json::from_slice(&bytes)?;
        let media = document
            .get("mediaType")
            .and_then(|value| value.as_str())
            .or(header_type.as_deref())
            .ok_or_else(|| Error::invalid("manifest has no media type"))?
            .parse::<MediaType>()?;
        if Document::of(&media).is_none() {
            return Err(Error::invalid("unsupported registry manifest media type"));
        }

        let descriptor = Descriptor::new(
            media,
            digest.parse()?,
            DescriptorSize::try_from(len_u64(bytes.len()))?,
        );
        Ok(Metadata { descriptor, bytes })
    }

    async fn collect(&mut self, root: &Descriptor, metadata: &mut Vec<Metadata>) -> Result<()> {
        let mut pending = vec![(root.clone(), 0)];
        let mut remaining = MAX_INDEX_DESCRIPTORS;
        while let Some((descriptor, depth)) = pending.pop() {
            if remaining == 0 || depth > MAX_INDEX_DEPTH {
                return Err(Error::Limit(Limit::IndexDepth));
            }

            remaining -= 1;
            if !descriptor_matches(&descriptor) {
                continue;
            }

            self.fetch_missing(Endpoint::Manifests, &descriptor, metadata)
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
                    self.fetch_missing(Endpoint::Blobs, &manifest.config, metadata)
                        .await?;
                }
                None => return Err(Error::invalid("unsupported nested manifest media type")),
            }

            check_metadata_budget(metadata)?;
        }
        Ok(())
    }

    async fn fetch_missing(
        &mut self,
        endpoint: Endpoint,
        descriptor: &Descriptor,
        metadata: &mut Vec<Metadata>,
    ) -> Result<()> {
        if metadata
            .iter()
            .all(|entry| entry.descriptor.digest != descriptor.digest)
        {
            metadata.push(self.metadata(endpoint, descriptor).await?);
        }
        Ok(())
    }

    pub(crate) async fn metadata(
        &mut self,
        endpoint: Endpoint,
        descriptor: &Descriptor,
    ) -> Result<Metadata> {
        selection::check_descriptor(descriptor, MAX_DOCUMENT_BYTES)?;
        let response = self.get(endpoint, descriptor.digest.as_ref(), 0).await?;
        let bytes = self.bytes(response, descriptor.size.get()).await?;
        verify(descriptor, &bytes)?;
        Ok(Metadata {
            descriptor: descriptor.clone(),
            bytes,
        })
    }

    // Downloads a blob to `path`, after the part of it that an earlier download
    // left there. An interrupted download keeps what it has.
    pub async fn download(&mut self, descriptor: &Descriptor, path: &Path) -> Result<()> {
        let expected = selection::check_descriptor(descriptor, MAX_SOURCE_BYTES)?;
        let size = descriptor.size.get();
        self.begin(size);
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .await?;
        let mut held = file.metadata().await?.len();
        if held > size {
            file.set_len(0).await?;
            held = 0;
        }

        let mut failures = 0;
        while held < size {
            let received = self.receive(descriptor, &mut file, held).await;
            file.flush().await?;
            let now = file.metadata().await?.len();
            match received {
                Ok(()) => {}
                Err(error) if error.interrupted() && (now > held || failures < MAX_RETRIES) => {
                    failures = if now > held { 0 } else { failures + 1 };
                    self.pause(RETRY_BACKOFF * (failures + 1)).await?;
                }
                Err(error) => return Err(error),
            }

            held = now;
        }

        file.sync_all().await?;
        drop(file);
        let downloaded = path.to_owned();
        let digest = task::spawn_blocking(move || ContentDigest::read(File::open(downloaded)?))
            .await
            .map_err(io::Error::from)??;
        if digest != expected {
            fs::remove_file(path).await?;
            return Err(Error::integrity());
        }
        Ok(())
    }

    async fn receive(
        &mut self,
        descriptor: &Descriptor,
        file: &mut AsyncFile,
        held: u64,
    ) -> Result<()> {
        let size = descriptor.size.get();
        let response = self
            .get(Endpoint::Blobs, descriptor.digest.as_ref(), held)
            .await?;
        let resumed = response.status() == StatusCode::PARTIAL_CONTENT
            && response
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|range| range.starts_with(&format!("bytes {held}-")));
        let mut count = if resumed { held } else { 0 };
        if !resumed {
            if response.status() == StatusCode::PARTIAL_CONTENT {
                return Err(Error::integrity());
            }

            file.set_len(0).await?;
        }

        check_length(&response, size - count)?;
        file.seek(SeekFrom::Start(count)).await?;
        let mut stream = response.bytes_stream();
        while let Some(chunk) = self.next_chunk(&mut stream).await? {
            count += len_u64(chunk.len());
            if count > size {
                file.set_len(0).await?;
                return Err(Error::integrity());
            }

            file.write_all(&chunk).await?;
        }

        if count != size {
            return Err(Error::integrity());
        }
        Ok(())
    }

    pub async fn fetch_layout(&mut self, image: &ResolvedImage, root: &Path) -> Result<()> {
        if &self.reference != image.reference() {
            return Err(Error::invalid(
                "resolution belongs to a different reference",
            ));
        }

        fs::create_dir(root).await?;
        let blobs = root.join(BLOBS_DIR);
        fs::create_dir_all(&blobs).await?;
        let mut written = HashSet::new();
        for metadata in &image.metadata {
            let digest = ContentDigest::try_from(&metadata.descriptor.digest)?;
            if written.insert(digest.clone()) {
                fs::write(blobs.join(digest.hex()), &metadata.bytes).await?;
            }
        }

        for layer in image.layers()? {
            let digest = ContentDigest::try_from(&layer.digest)?;
            if written.insert(digest.clone()) {
                self.download(&layer, &blobs.join(digest.hex())).await?;
            }
        }

        for (name, bytes) in layout_files(image.manifest.clone())? {
            fs::write(root.join(name), bytes).await?;
        }
        Ok(())
    }
}

fn verify(descriptor: &Descriptor, bytes: &[u8]) -> Result<()> {
    let digest = selection::check_descriptor(descriptor, MAX_DOCUMENT_BYTES)?;
    if len_u64(bytes.len()) != descriptor.size.get() || ContentDigest::of(bytes) != digest {
        return Err(Error::integrity());
    }
    Ok(())
}

fn check_metadata_budget(metadata: &[Metadata]) -> Result<()> {
    let bytes: usize = metadata.iter().map(|entry| entry.bytes.len()).sum();
    if bytes > MAX_METADATA_BYTES || metadata.len() > MAX_METADATA_OBJECTS {
        return Err(Error::Limit(Limit::MetadataEntries));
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
            Some(old) if old != size => return Err(Error::integrity()),
            Some(_) => {}
            None => {
                total = total
                    .checked_add(size)
                    .filter(|total| *total <= MAX_SOURCE_BYTES)
                    .ok_or(Error::Limit(Limit::SourceBytes))?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
