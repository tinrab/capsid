//! OCI Image 1.1.1 models. Platform selection remains a caller policy.
mod annotations;
pub mod legacy;
mod models;
mod vocabulary;
use crate::{
    Validate, ValidationError,
    validation::{invalid, timestamp},
};
pub use annotations::*;
pub use models::*;
pub use vocabulary::*;

/// Version of the standard used to maintain these models.
pub const SPEC_VERSION: &str = "1.1.1";
/// The layout file format has its own version, independent of SPEC_VERSION.
pub const LAYOUT_VERSION: &str = "1.0.0";
/// Schema version shared by manifests and indexes.
pub const SCHEMA_VERSION: u32 = 2;

impl Descriptor {
    /// Construct a descriptor with its mandatory content identity.
    pub fn new(media_type: MediaType, digest: crate::Digest, size: crate::DescriptorSize) -> Self {
        Self {
            media_type,
            digest,
            size,
            urls: None,
            annotations: None,
            data: None,
            platform: None,
            artifact_type: None,
            extensions: Default::default(),
        }
    }
    /// Compare the content target, independently of annotations or transport hints.
    pub fn same_target(&self, other: &Self) -> bool {
        self.media_type == other.media_type
            && self.digest == other.digest
            && self.size == other.size
    }
}
impl Platform {
    /// Construct a platform with no additional CPU or OS requirements.
    pub fn new(os: Os, architecture: Arch) -> Self {
        Self {
            os,
            architecture,
            os_version: None,
            os_features: None,
            variant: None,
            extensions: Default::default(),
        }
    }
}
impl ImageIndex {
    /// Construct an OCI index with schema version 2.
    pub fn new(manifests: Vec<Descriptor>) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            media_type: Some(MediaType::ImageIndex),
            artifact_type: None,
            manifests,
            subject: None,
            annotations: None,
            extensions: Default::default(),
        }
    }
}
impl ImageManifest {
    /// Construct an OCI image manifest with schema version 2.
    pub fn new(config: Descriptor, layers: Vec<Descriptor>) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            media_type: Some(MediaType::ImageManifest),
            artifact_type: None,
            config,
            layers,
            subject: None,
            annotations: None,
            extensions: Default::default(),
        }
    }
}
impl RootFs {
    /// Construct the standard ordered layer-content list.
    pub fn layers(diff_ids: Vec<crate::Digest>) -> Self {
        Self {
            kind: "layers".into(),
            diff_ids,
            extensions: Default::default(),
        }
    }
}
impl ImageConfiguration {
    /// Construct image metadata without inventing a platform or execution policy.
    pub fn new(os: Os, architecture: Arch, rootfs: RootFs) -> Self {
        Self {
            os,
            architecture,
            rootfs,
            created: None,
            author: None,
            os_version: None,
            os_features: None,
            variant: None,
            config: None,
            history: None,
            extensions: Default::default(),
        }
    }
}
impl OciLayout {
    /// Construct the current layout header.
    pub fn new() -> Self {
        Self {
            version: LAYOUT_VERSION.into(),
            extensions: Default::default(),
        }
    }
}
impl Default for OciLayout {
    fn default() -> Self {
        Self::new()
    }
}
impl Validate for MediaType {
    fn validate(&self) -> Result<(), ValidationError> {
        let value = self.as_ref();
        let Some((kind, sub)) = value.split_once('/') else {
            return Err(invalid("expected a media type"));
        };
        let valid = |part: &str| {
            !part.is_empty()
                && part.len() <= 127
                && part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"!#$&-^_.+".contains(&c))
                && part.as_bytes()[0].is_ascii_alphanumeric()
        };
        if !valid(kind) || !valid(sub) {
            return Err(invalid("invalid media type"));
        }
        Ok(())
    }
}
impl Validate for Os {
    fn validate(&self) -> Result<(), ValidationError> {
        crate::validation::identifier(&self.to_string())
    }
}
impl Validate for Arch {
    fn validate(&self) -> Result<(), ValidationError> {
        crate::validation::identifier(&self.to_string())
    }
}

fn validate_descriptor(value: &Descriptor) -> Result<(), ValidationError> {
    if let Some(urls) = &value.urls {
        for (index, uri) in urls.iter().enumerate() {
            if fluent_uri::Uri::parse(uri.as_str()).is_err() {
                return Err(invalid("expected an RFC 3986 URI")
                    .at(index.to_string())
                    .at("urls"));
            }
        }
    }
    if let Some(data) = &value.data {
        use base64::Engine;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(data)
            .map_err(|_| invalid("expected RFC 4648 base64").at("data"))?;
        if decoded.len() as u64 != value.size.get() {
            return Err(invalid("embedded data differs from descriptor size").at("data"));
        }
        // Cryptographic verification remains the consumer's responsibility.
    }
    if let Some(annotations) = &value.annotations {
        annotations_valid(annotations)?;
    }
    Ok(())
}
fn annotations_valid(
    value: &std::collections::BTreeMap<String, String>,
) -> Result<(), ValidationError> {
    if value.keys().any(String::is_empty) {
        return Err(invalid("annotation keys must not be empty").at("annotations"));
    }
    Ok(())
}
fn validate_image_configuration(value: &ImageConfiguration) -> Result<(), ValidationError> {
    if let Some(created) = &value.created {
        timestamp(created).map_err(|e| e.at("created"))?;
    }
    Ok(())
}
fn validate_history(value: &History) -> Result<(), ValidationError> {
    if let Some(created) = &value.created {
        timestamp(created).map_err(|e| e.at("created"))?;
    }
    Ok(())
}
fn validate_root_fs(value: &RootFs) -> Result<(), ValidationError> {
    if value.kind != "layers" {
        return Err(invalid("rootfs type must be layers").at("type"));
    }
    Ok(())
}
fn validate_image_index(value: &ImageIndex) -> Result<(), ValidationError> {
    if value.schema_version != SCHEMA_VERSION {
        return Err(invalid("schemaVersion must be 2").at("schemaVersion"));
    }
    if value.media_type.as_ref().is_some_and(|media| {
        !matches!(
            media.as_ref(),
            "application/vnd.oci.image.index.v1+json"
                | "application/vnd.docker.distribution.manifest.list.v2+json"
        )
    }) {
        return Err(invalid("unexpected index media type").at("mediaType"));
    }
    if let Some(annotations) = &value.annotations {
        annotations_valid(annotations)?;
    }
    Ok(())
}
fn validate_image_manifest(value: &ImageManifest) -> Result<(), ValidationError> {
    if value.schema_version != SCHEMA_VERSION {
        return Err(invalid("schemaVersion must be 2").at("schemaVersion"));
    }
    if value.media_type.as_ref().is_some_and(|media| {
        !matches!(
            media.as_ref(),
            "application/vnd.oci.image.manifest.v1+json"
                | "application/vnd.docker.distribution.manifest.v2+json"
        )
    }) {
        return Err(invalid("unexpected manifest media type").at("mediaType"));
    }
    if let Some(annotations) = &value.annotations {
        annotations_valid(annotations)?;
    }
    Ok(())
}
fn validate_oci_layout(value: &OciLayout) -> Result<(), ValidationError> {
    if value.version != LAYOUT_VERSION {
        return Err(invalid("unsupported image layout version").at("imageLayoutVersion"));
    }
    Ok(())
}
