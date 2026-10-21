//! Historical Docker and draft artifact formats, outside the OCI 1.1 models.
use super::{Descriptor, MediaType};
use crate::{Validate, ValidationError};

/// Historical unqualified image-version label, used by RHEL UBI images.
pub const LABEL_VERSION: &str = "version";
use serde::{Deserialize, Serialize};

/// Historical draft artifact manifest. New artifacts use ordinary OCI manifests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactManifest {
    /// Historical artifact manifest media type.
    pub media_type: MediaType,
    /// Artifact payload type.
    pub artifact_type: MediaType,
    /// Ordered artifact content descriptors.
    #[serde(default)]
    pub blobs: Vec<Descriptor>,
    /// Optional referenced manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<Descriptor>,
    /// Optional metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<std::collections::BTreeMap<String, String>>,
    /// Additional extension properties.
    #[serde(flatten)]
    pub extensions: crate::Extensions,
}
impl Validate for ArtifactManifest {
    fn validate(&self) -> Result<(), ValidationError> {
        crate::validation::extensions(
            &self.extensions,
            &[
                "mediaType",
                "artifactType",
                "blobs",
                "subject",
                "annotations",
            ],
        )?;
        self.media_type.validate()?;
        self.artifact_type.validate()?;
        self.blobs.validate()?;
        self.subject.validate()
    }
}
impl MediaType {
    /// Equivalent Docker schema-2 media type, when a mapping exists.
    pub fn docker_v2s2(&self) -> Option<&'static str> {
        match self {
            Self::ImageIndex => Some("application/vnd.docker.distribution.manifest.list.v2+json"),
            Self::ImageManifest => Some("application/vnd.docker.distribution.manifest.v2+json"),
            Self::ImageConfig => Some("application/vnd.docker.container.image.v1+json"),
            Self::ImageLayerGzip => Some("application/vnd.docker.image.rootfs.diff.tar.gzip"),
            _ => None,
        }
    }
}
