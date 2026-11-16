use super::{Descriptor, MediaType};
use crate::{Validate, ValidationError};

pub const LABEL_VERSION: &str = "version";

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactManifest {
    pub media_type: MediaType,

    pub artifact_type: MediaType,

    #[serde(default)]
    pub blobs: Vec<Descriptor>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<Descriptor>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<std::collections::BTreeMap<String, String>>,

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
