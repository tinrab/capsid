mod models;
mod vocabulary;

use std::collections::BTreeMap;

pub use models::{
    Descriptor, History, ImageConfig, ImageConfiguration, ImageIndex, ImageManifest, OciLayout,
    Platform, RootFs,
};
pub use vocabulary::{Arch, MediaType, Os};

use base64::engine::general_purpose;
use capsid_core::len_u64;

use crate::{ValidationError, validation::timestamp};

// The name of a manifest in the index of a layout.
pub const ANNOTATION_REF_NAME: &str = "org.opencontainers.image.ref.name";

pub const LAYOUT_VERSION: &str = "1.0.0";

pub const SCHEMA_VERSION: u32 = 2;

impl Descriptor {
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
}

impl Platform {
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
    pub fn layers(diff_ids: Vec<crate::Digest>) -> Self {
        Self {
            kind: "layers".into(),
            diff_ids,
            extensions: Default::default(),
        }
    }
}

impl ImageConfiguration {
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

fn validate_descriptor(value: &Descriptor) -> Result<(), ValidationError> {
    if let Some(urls) = &value.urls {
        for (index, uri) in urls.iter().enumerate() {
            if fluent_uri::Uri::parse(uri.as_str()).is_err() {
                return Err(ValidationError::invalid("expected an RFC 3986 URI")
                    .at(index.to_string())
                    .at("urls"));
            }
        }
    }

    if let Some(data) = &value.data {
        use base64::Engine;
        // no-slop-allow: no-discarded-error -- the decoder says only where it stopped, and the path names the field
        let decoded = general_purpose::STANDARD
            .decode(data)
            .map_err(|_| ValidationError::invalid("expected RFC 4648 base64").at("data"))?;
        if len_u64(decoded.len()) != value.size.get() {
            return Err(
                ValidationError::invalid("embedded data differs from descriptor size").at("data"),
            );
        }
        // Cryptographic verification remains the consumer's responsibility.
    }

    if let Some(annotations) = &value.annotations {
        annotations_valid(annotations)?;
    }
    Ok(())
}

fn annotations_valid(value: &BTreeMap<String, String>) -> Result<(), ValidationError> {
    if value.keys().any(String::is_empty) {
        return Err(
            ValidationError::invalid("annotation keys must not be empty").at("annotations"),
        );
    }
    Ok(())
}

fn validate_image_configuration(value: &ImageConfiguration) -> Result<(), ValidationError> {
    if let Some(created) = &value.created {
        timestamp(created).map_err(|error| error.at("created"))?;
    }
    Ok(())
}

fn validate_history(value: &History) -> Result<(), ValidationError> {
    if let Some(created) = &value.created {
        timestamp(created).map_err(|error| error.at("created"))?;
    }
    Ok(())
}

fn validate_root_fs(value: &RootFs) -> Result<(), ValidationError> {
    if value.kind != "layers" {
        return Err(ValidationError::invalid("rootfs type must be layers").at("type"));
    }
    Ok(())
}

fn validate_image_index(value: &ImageIndex) -> Result<(), ValidationError> {
    if value.schema_version != SCHEMA_VERSION {
        return Err(ValidationError::invalid("schemaVersion must be 2").at("schemaVersion"));
    }

    if value.media_type.as_ref().is_some_and(|media| {
        !matches!(media, MediaType::ImageIndex | MediaType::DockerManifestList)
    }) {
        return Err(ValidationError::invalid("unexpected index media type").at("mediaType"));
    }

    if let Some(annotations) = &value.annotations {
        annotations_valid(annotations)?;
    }
    Ok(())
}

fn validate_image_manifest(value: &ImageManifest) -> Result<(), ValidationError> {
    if value.schema_version != SCHEMA_VERSION {
        return Err(ValidationError::invalid("schemaVersion must be 2").at("schemaVersion"));
    }

    if value
        .media_type
        .as_ref()
        .is_some_and(|media| !matches!(media, MediaType::ImageManifest | MediaType::DockerManifest))
    {
        return Err(ValidationError::invalid("unexpected manifest media type").at("mediaType"));
    }

    if let Some(annotations) = &value.annotations {
        annotations_valid(annotations)?;
    }
    Ok(())
}

fn validate_oci_layout(value: &OciLayout) -> Result<(), ValidationError> {
    if value.version != LAYOUT_VERSION {
        return Err(
            ValidationError::invalid("unsupported image layout version").at("imageLayoutVersion")
        );
    }
    Ok(())
}
