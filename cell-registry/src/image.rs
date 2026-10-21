use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};

use cell_image::{ContentDigest, platform};
use cell_oci_spec::image::{Descriptor, ImageConfiguration, ImageIndex, ImageManifest};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::{
    Error, RegistryReference, RegistrySession, Result,
    transport::{JSON_LIMIT, check_length},
};

const SOURCE_LIMIT: u64 = 512 * 1024 * 1024;
const METADATA_LIMIT: usize = 8 * 1024 * 1024;

/// Exact, verified manifest or configuration bytes. Authentication is never stored.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metadata {
    /// Descriptor identifying these exact bytes.
    pub descriptor: Descriptor,
    /// Bounded raw JSON, without reserialization or digest conversion.
    pub bytes: Vec<u8>,
}

/// Immutable resolution that can be persisted before downloading layer content.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "ResolutionWire", into = "ResolutionWire")]
pub struct ResolvedImage {
    selection_policy: SelectionPolicy,
    reference: RegistryReference,
    root: Descriptor,
    manifest: Descriptor,
    metadata: Vec<Metadata>,
}

// Existing resolutions must retain their original selection semantics on replay.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SelectionPolicy {
    #[default]
    Legacy,
    LinuxAmd64V1,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionWire {
    #[serde(default)]
    selection_policy: SelectionPolicy,
    reference: RegistryReference,
    root: Descriptor,
    manifest: Descriptor,
    metadata: Vec<Metadata>,
}

impl TryFrom<ResolutionWire> for ResolvedImage {
    type Error = Error;
    fn try_from(value: ResolutionWire) -> Result<Self> {
        let size: usize = value.metadata.iter().map(|entry| entry.bytes.len()).sum();
        if size > METADATA_LIMIT || value.metadata.len() > 256 {
            return Err(Error::Limit("metadata collection limit"));
        }
        for entry in &value.metadata {
            verify(&entry.descriptor, &entry.bytes)?;
        }
        if value
            .reference
            .digest()
            .is_some_and(|digest| digest != value.root.digest.as_ref())
        {
            return Err(Error::Integrity);
        }
        let manifest = select_with_policy(&value.root, &value.metadata, value.selection_policy)?;
        if !same_persisted_descriptor(&manifest, &value.manifest) {
            return Err(Error::Integrity);
        }
        let image = image_manifest(&manifest, &value.metadata)?;
        let mut unique = value
            .metadata
            .iter()
            .map(|entry| entry.descriptor.digest.to_string())
            .collect::<HashSet<_>>();
        let mut total = size as u64;
        let mut sizes = value
            .metadata
            .iter()
            .map(|entry| {
                (
                    entry.descriptor.digest.to_string(),
                    entry.descriptor.size.get(),
                )
            })
            .collect::<HashMap<_, _>>();
        for layer in &image.layers {
            if sizes
                .insert(layer.digest.to_string(), layer.size.get())
                .is_some_and(|old| old != layer.size.get())
            {
                return Err(Error::Integrity);
            }
            if unique.insert(layer.digest.to_string()) {
                total = total
                    .checked_add(layer.size.get())
                    .ok_or(Error::Limit("source size overflow"))?;
            }
        }
        if total > SOURCE_LIMIT {
            return Err(Error::Limit("512 MiB image source limit"));
        }
        Ok(Self {
            selection_policy: value.selection_policy,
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
            selection_policy: value.selection_policy,
            reference: value.reference,
            root: value.root,
            manifest: value.manifest,
            metadata: value.metadata,
        }
    }
}

impl ResolvedImage {
    /// Normalized source reference, before selection of an index member.
    pub fn reference(&self) -> &RegistryReference {
        &self.reference
    }
    /// Digest of the tag's response, or the explicitly requested digest.
    pub fn root(&self) -> &Descriptor {
        &self.root
    }
    /// Selected Linux amd64 application manifest, preserving its original media type.
    pub fn manifest(&self) -> &Descriptor {
        &self.manifest
    }
    /// Verified root, index, image, and configuration JSON needed for resolution.
    pub fn metadata(&self) -> &[Metadata] {
        &self.metadata
    }
    /// Selected manifest's layer descriptors, validated before blob acquisition.
    pub fn layers(&self) -> Result<Vec<Descriptor>> {
        Ok(image_manifest(&self.manifest, &self.metadata)?
            .layers
            .clone())
    }
}

impl RegistrySession {
    /// Resolve a tag or digest to a validated Linux amd64 manifest and configuration.
    /// No layer content is downloaded by this operation.
    pub async fn resolve(&mut self) -> Result<ResolvedImage> {
        let selector = self.reference.selector().to_owned();
        let response = self.get("manifests", &selector).await?;
        let header_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(|value| value.split(';').next().unwrap_or("").trim().to_owned());
        let header_digest = response
            .headers()
            .get("docker-content-digest")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let bytes = self.bytes(response, JSON_LIMIT).await?;
        let digest = ContentDigest::read(bytes.as_slice())?;
        if self
            .reference
            .digest()
            .is_some_and(|expected| expected != digest.to_string())
            || header_digest
                .as_ref()
                .is_some_and(|expected| expected != &digest.to_string())
        {
            return Err(Error::Integrity);
        }
        let json: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|_| Error::Invalid("invalid registry manifest JSON"))?;
        let media = json
            .get("mediaType")
            .and_then(|value| value.as_str())
            .or(header_type.as_deref())
            .ok_or(Error::Invalid("manifest has no media type"))?;
        if !is_index(media) && !is_manifest(media) {
            return Err(Error::Invalid("unsupported registry manifest media type"));
        }
        let root: Descriptor = serde_json::from_value(
            serde_json::json!({"mediaType":media,"digest":digest,"size":bytes.len()}),
        )
        .map_err(|_| Error::Invalid("invalid root descriptor"))?;
        let mut metadata = vec![Metadata {
            descriptor: root.clone(),
            bytes,
        }];
        let mut pending = vec![(root.clone(), 0)];
        let mut remaining = 128;
        while let Some((descriptor, depth)) = pending.pop() {
            if remaining == 0 || depth > 4 {
                return Err(Error::Limit("index depth or descriptor budget"));
            }
            remaining -= 1;
            if !platform::descriptor_matches(&descriptor) {
                continue;
            }
            if metadata
                .iter()
                .all(|entry| entry.descriptor.digest != descriptor.digest)
            {
                metadata.push(self.metadata("manifests", &descriptor).await?);
            }
            if is_index(descriptor.media_type.as_ref()) {
                let index: ImageIndex = decode(&descriptor, &metadata)?;
                if index.schema_version != 2 || index.manifests.len() > remaining {
                    return Err(Error::Limit("index descriptor budget"));
                }
                pending.extend(
                    index
                        .manifests
                        .iter()
                        .rev()
                        .cloned()
                        .map(|child| (child, depth + 1)),
                );
            } else if is_manifest(descriptor.media_type.as_ref()) {
                let manifest = image_manifest(&descriptor, &metadata)?;
                if metadata
                    .iter()
                    .all(|entry| entry.descriptor.digest != manifest.config.digest)
                {
                    metadata.push(self.metadata("blobs", &manifest.config).await?);
                }
            } else {
                return Err(Error::Invalid("unsupported nested manifest media type"));
            }
            if metadata
                .iter()
                .map(|entry| entry.bytes.len())
                .sum::<usize>()
                > METADATA_LIMIT
            {
                return Err(Error::Limit("metadata collection limit"));
            }
        }
        let selected = select(&root, &metadata)?;
        ResolutionWire {
            selection_policy: SelectionPolicy::LinuxAmd64V1,
            reference: self.reference.clone(),
            root,
            manifest: selected,
            metadata,
        }
        .try_into()
    }

    async fn metadata(&mut self, kind: &str, descriptor: &Descriptor) -> Result<Metadata> {
        check_descriptor(descriptor, JSON_LIMIT)?;
        let response = self.get(kind, descriptor.digest.as_ref()).await?;
        let bytes = self.bytes(response, descriptor.size.get()).await?;
        verify(descriptor, &bytes)?;
        Ok(Metadata {
            descriptor: descriptor.clone(),
            bytes,
        })
    }

    /// Stream one verified blob to a new, caller-owned staging file. Failure or
    /// cancellation removes this partial file. Callers publish it only on success.
    pub async fn download(&mut self, descriptor: &Descriptor, path: &Path) -> Result<()> {
        check_descriptor(descriptor, SOURCE_LIMIT)?;
        let response = self.get("blobs", descriptor.digest.as_ref()).await?;
        check_length(&response, descriptor.size.get())?;
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .await?;
        let mut partial = Partial(Some(path.to_owned()));
        let mut stream = response.bytes_stream();
        let (mut count, mut hash) = (0u64, Sha256::new());
        while let Some(chunk) = tokio::time::timeout_at(self.deadline, stream.next())
            .await
            .map_err(|_| Error::Timeout)?
        {
            let chunk = chunk.map_err(|error| {
                if error.is_timeout() {
                    Error::Timeout
                } else {
                    Error::Transport
                }
            })?;
            count += chunk.len() as u64;
            if count > descriptor.size.get() {
                return Err(Error::Integrity);
            }
            hash.update(&chunk);
            tokio::time::timeout_at(self.deadline, file.write_all(&chunk))
                .await
                .map_err(|_| Error::Timeout)??;
        }
        if count != descriptor.size.get()
            || format!("sha256:{:x}", hash.finalize()) != descriptor.digest.to_string()
        {
            return Err(Error::Integrity);
        }
        tokio::time::timeout_at(self.deadline, file.sync_all())
            .await
            .map_err(|_| Error::Timeout)??;
        partial.0 = None;
        Ok(())
    }

    /// Materialize an OCI layout containing opaque blobs, never extracted layers.
    /// The destination must be new and owned by the caller's acquisition job.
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
            if written.insert(metadata.descriptor.digest.to_string()) {
                let path = blobs.join(
                    metadata
                        .descriptor
                        .digest
                        .to_string()
                        .trim_start_matches("sha256:"),
                );
                tokio::fs::write(path, &metadata.bytes).await?;
            }
        }
        for layer in image.layers()? {
            if written.insert(layer.digest.to_string()) {
                self.download(
                    &layer,
                    &blobs.join(layer.digest.to_string().trim_start_matches("sha256:")),
                )
                .await?;
            }
        }
        tokio::fs::write(
            root.join("oci-layout"),
            b"{\"imageLayoutVersion\":\"1.0.0\"}",
        )
        .await?;
        let index = serde_json::to_vec(
            &serde_json::json!({"schemaVersion":2,"manifests":[image.manifest]}),
        )
        .map_err(|_| Error::Invalid("invalid layout index"))?;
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
    check_descriptor(descriptor, JSON_LIMIT)?;
    if bytes.len() as u64 != descriptor.size.get()
        || ContentDigest::read(bytes)?.to_string() != descriptor.digest.to_string()
    {
        return Err(Error::Integrity);
    }
    Ok(())
}
fn decode<T: serde::de::DeserializeOwned + cell_oci_spec::Validate>(
    descriptor: &Descriptor,
    metadata: &[Metadata],
) -> Result<T> {
    let entry = metadata
        .iter()
        .find(|entry| entry.descriptor.digest == descriptor.digest)
        .ok_or(Error::Invalid("resolution is missing metadata"))?;
    verify(descriptor, &entry.bytes)?;
    if is_index(descriptor.media_type.as_ref()) || is_manifest(descriptor.media_type.as_ref()) {
        let object: serde_json::Value = serde_json::from_slice(&entry.bytes)
            .map_err(|_| Error::Invalid("invalid manifest JSON"))?;
        if object
            .get("mediaType")
            .is_some_and(|media| media.as_str() != Some(descriptor.media_type.as_ref()))
        {
            return Err(Error::Integrity);
        }
    }
    cell_oci_spec::json::from_slice(&entry.bytes).map_err(|_| Error::Invalid("invalid image JSON"))
}

// Older receipts did not retain unknown descriptor properties. Compare every
// previously modeled field, while content verification still uses exact bytes.
fn same_persisted_descriptor(actual: &Descriptor, saved: &Descriptor) -> bool {
    let known_fields = |descriptor: &Descriptor| {
        let mut descriptor = descriptor.clone();
        descriptor.extensions.clear();
        if let Some(platform) = &mut descriptor.platform {
            platform.extensions.clear();
        }
        descriptor
    };
    known_fields(actual) == known_fields(saved)
}
fn check_descriptor(descriptor: &Descriptor, maximum: u64) -> Result<()> {
    descriptor
        .digest
        .to_string()
        .parse::<ContentDigest>()
        .map_err(|_| Error::Invalid("only SHA-256 descriptors are supported"))?;
    if descriptor.size.get() > maximum {
        return Err(Error::Limit("descriptor byte limit"));
    }
    if descriptor
        .urls
        .as_ref()
        .is_some_and(|urls| !urls.is_empty())
    {
        return Err(Error::Invalid("external descriptor URLs are unsupported"));
    }
    Ok(())
}
fn is_index(media: &str) -> bool {
    matches!(
        media,
        "application/vnd.oci.image.index.v1+json"
            | "application/vnd.docker.distribution.manifest.list.v2+json"
    )
}
fn is_manifest(media: &str) -> bool {
    matches!(
        media,
        "application/vnd.oci.image.manifest.v1+json"
            | "application/vnd.docker.distribution.manifest.v2+json"
    )
}

fn image_manifest(descriptor: &Descriptor, metadata: &[Metadata]) -> Result<ImageManifest> {
    let manifest: ImageManifest = decode(descriptor, metadata)?;
    if manifest.schema_version != 2
        || manifest.layers.len() > 128
        || manifest.artifact_type.is_some()
    {
        return Err(Error::Invalid("unsupported application image manifest"));
    }
    if !matches!(
        manifest.config.media_type.as_ref(),
        "application/vnd.oci.image.config.v1+json"
            | "application/vnd.docker.container.image.v1+json"
    ) {
        return Err(Error::Invalid("unsupported image configuration media type"));
    }
    check_descriptor(&manifest.config, JSON_LIMIT)?;
    let mut bytes = manifest.config.size.get();
    for layer in &manifest.layers {
        check_descriptor(layer, SOURCE_LIMIT)?;
        if !matches!(
            layer.media_type.as_ref(),
            "application/vnd.oci.image.layer.v1.tar"
                | "application/vnd.oci.image.layer.v1.tar+gzip"
                | "application/vnd.docker.image.rootfs.diff.tar.gzip"
        ) {
            return Err(Error::Invalid("unsupported image layer media type"));
        }
        bytes = bytes
            .checked_add(layer.size.get())
            .ok_or(Error::Limit("source size overflow"))?;
    }
    if bytes > SOURCE_LIMIT {
        return Err(Error::Limit("512 MiB image source limit"));
    }
    Ok(manifest)
}

fn select(root: &Descriptor, metadata: &[Metadata]) -> Result<Descriptor> {
    select_with_policy(root, metadata, SelectionPolicy::LinuxAmd64V1)
}

fn select_with_policy(
    root: &Descriptor,
    metadata: &[Metadata],
    policy: SelectionPolicy,
) -> Result<Descriptor> {
    let mut pending = vec![(root.clone(), 0)];
    let (mut remaining, mut candidates) = (128, Vec::new());
    while let Some((descriptor, depth)) = pending.pop() {
        if remaining == 0 || depth > 4 {
            return Err(Error::Limit("index depth or descriptor budget"));
        }
        remaining -= 1;
        if !platform::descriptor_matches(&descriptor) {
            continue;
        }
        if is_index(descriptor.media_type.as_ref()) {
            let index: ImageIndex = match policy {
                SelectionPolicy::LinuxAmd64V1 => decode(&descriptor, metadata)?,
                SelectionPolicy::Legacy => {
                    // oci-spec 0.10.0 ignored dotted platform fields in indexes.
                    // Reproduce that decoder only for already committed resolutions.
                    let mut value: serde_json::Value = decode(&descriptor, metadata)?;
                    if let Some(children) = value["manifests"].as_array_mut() {
                        for child in children {
                            if let Some(platform) = child["platform"].as_object_mut() {
                                platform.remove("os.features");
                                platform.remove("os.version");
                            }
                        }
                    }
                    let index: ImageIndex = serde_json::from_value(value)
                        .map_err(|_| Error::Invalid("invalid image JSON"))?;
                    cell_oci_spec::Validate::validate(&index)
                        .map_err(|_| Error::Invalid("invalid image JSON"))?;
                    index
                }
            };
            if index.schema_version != 2 || index.manifests.len() > remaining {
                return Err(Error::Limit("index descriptor budget"));
            }
            pending.extend(
                index
                    .manifests
                    .iter()
                    .cloned()
                    .map(|child| (child, depth + 1)),
            );
        } else if is_manifest(descriptor.media_type.as_ref()) {
            let image = image_manifest(&descriptor, metadata)?;
            let config: ImageConfiguration = decode(&image.config, metadata)?;
            if !platform::configuration_matches(&config) {
                if matches!(policy, SelectionPolicy::Legacy)
                    && config.os == cell_oci_spec::image::Os::Linux
                    && config.architecture == cell_oci_spec::image::Arch::Amd64
                {
                    return Err(Error::UnsupportedPlatform(
                        "requires Linux amd64 without additional OS features",
                    ));
                }
                continue;
            }
            if config.rootfs.kind != "layers" || config.rootfs.diff_ids.len() != image.layers.len()
            {
                return Err(Error::Invalid(
                    "unsupported rootfs type or inconsistent layer count",
                ));
            }
            for digest in &config.rootfs.diff_ids {
                digest
                    .as_str()
                    .parse::<ContentDigest>()
                    .map_err(|_| Error::Invalid("unsupported layer DiffID"))?;
            }
            candidates.push(descriptor);
        } else {
            return Err(Error::Invalid("unsupported nested manifest media type"));
        }
    }
    match candidates.as_slice() {
        [image] => Ok(image.clone()),
        [] => Err(Error::UnsupportedPlatform("no matching Linux amd64 image")),
        _ => Err(Error::Invalid("ambiguous Linux amd64 image selection")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn pre_port_resolution_fixtures_remain_readable() -> Result<()> {
        for bytes in [
            include_bytes!("../../cell-oci-spec/tests/fixtures/cell-current-resolution.json")
                .as_slice(),
            include_bytes!("../../cell-oci-spec/tests/fixtures/cell-legacy-resolution.json")
                .as_slice(),
        ] {
            let restored: ResolvedImage =
                serde_json::from_slice(bytes).map_err(|_| Error::Integrity)?;
            let saved = serde_json::to_vec(&restored).map_err(|_| Error::Integrity)?;
            let restored_again: ResolvedImage =
                serde_json::from_slice(&saved).map_err(|_| Error::Integrity)?;
            assert_eq!(restored.manifest(), restored_again.manifest());
        }
        Ok(())
    }

    fn metadata(entries: &mut Vec<Metadata>, value: Value, media: &str) -> Result<Descriptor> {
        let bytes = serde_json::to_vec(&value).map_err(|_| Error::Invalid("test JSON"))?;
        let descriptor: Descriptor = serde_json::from_value(json!({
            "mediaType":media,"digest":format!("sha256:{:x}",Sha256::digest(&bytes)),"size":bytes.len()
        })).map_err(|_| Error::Invalid("test descriptor"))?;
        entries.push(Metadata {
            descriptor: descriptor.clone(),
            bytes,
        });
        Ok(descriptor)
    }

    fn candidate(entries: &mut Vec<Metadata>, changes: Value) -> Result<Descriptor> {
        let mut config =
            json!({"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}});
        config
            .as_object_mut()
            .ok_or(Error::Invalid("test config"))?
            .extend(
                changes
                    .as_object()
                    .ok_or(Error::Invalid("test changes"))?
                    .clone(),
            );
        let config = metadata(entries, config, "application/vnd.oci.image.config.v1+json")?;
        metadata(
            entries,
            json!({"schemaVersion":2,"config":config,"layers":[]}),
            "application/vnd.oci.image.manifest.v1+json",
        )
    }

    #[test]
    fn unsupported_config_profiles_do_not_hide_the_supported_index_entry() -> Result<()> {
        for changes in [
            json!({"variant":"v3"}),
            json!({"os.features":["required-feature"]}),
        ] {
            let mut entries = Vec::new();
            let supported = candidate(&mut entries, json!({}))?;
            let unsupported = candidate(&mut entries, changes)?;
            let root = metadata(
                &mut entries,
                json!({"schemaVersion":2,"manifests":[supported,unsupported]}),
                "application/vnd.oci.image.index.v1+json",
            )?;
            assert_eq!(select(&root, &entries)?, supported);
        }
        Ok(())
    }
    #[test]
    fn unsupported_only_and_ambiguous_indexes_fail() -> Result<()> {
        let mut entries = Vec::new();
        let unsupported = candidate(&mut entries, json!({"variant":"v3"}))?;
        assert!(matches!(
            select(&unsupported, &entries),
            Err(Error::UnsupportedPlatform(_))
        ));
        let supported = candidate(&mut entries, json!({"variant":"v1"}))?;
        assert_eq!(select(&supported, &entries)?, supported);
        let other = candidate(&mut entries, json!({}))?;
        let root = metadata(
            &mut entries,
            json!({"schemaVersion":2,"manifests":[supported,other]}),
            "application/vnd.oci.image.index.v1+json",
        )?;
        assert!(select(&root, &entries).is_err());
        Ok(())
    }

    #[test]
    fn committed_legacy_resolution_retains_its_selection_rules() -> Result<()> {
        let mut entries = Vec::new();
        let supported = candidate(&mut entries, json!({}))?;
        let mut child = serde_json::to_value(&supported).map_err(|_| Error::Integrity)?;
        child["platform"] = json!({"os":"linux","architecture":"amd64","os.features":["required"]});
        let root = metadata(
            &mut entries,
            json!({"schemaVersion":2,"manifests":[child]}),
            "application/vnd.oci.image.index.v1+json",
        )?;
        assert!(matches!(
            select(&root, &entries),
            Err(Error::UnsupportedPlatform(_))
        ));
        let selected = select_with_policy(&root, &entries, SelectionPolicy::Legacy)?;
        assert_eq!(selected.digest, supported.digest);
        let wire = ResolutionWire {
            selection_policy: SelectionPolicy::Legacy,
            reference: "localhost/example:latest".parse()?,
            root,
            manifest: selected.clone(),
            metadata: entries,
        };
        let mut saved = serde_json::to_value(wire).map_err(|_| Error::Integrity)?;
        saved
            .as_object_mut()
            .ok_or(Error::Integrity)?
            .remove("selection_policy");
        let restored: ResolvedImage =
            serde_json::from_value(saved).map_err(|_| Error::Integrity)?;
        assert_eq!(restored.manifest(), &selected);
        let mut saved = serde_json::to_value(restored).map_err(|_| Error::Integrity)?;
        assert_eq!(saved["selection_policy"], "legacy");
        saved["selection_policy"] = json!("future");
        assert!(serde_json::from_value::<ResolvedImage>(saved).is_err());
        Ok(())
    }
}
