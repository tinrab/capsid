use capsid_core::len_u64;
use capsid_oci_spec::{
    DescriptorSize,
    image::{Descriptor, ImageManifest, MediaType},
    json,
};
use capsid_protocol::ContentDigest;

use crate::{Error, MAX_DOCUMENT_BYTES, Result, selection::check_descriptor};

const BUNDLE_TYPE: &str = "application/vnd.capsid.bundle.v1";

const SCRIPT_TYPE: &str = "application/vnd.capsid.script.v1";

const SCRIPT_CONFIG: &str = "application/vnd.capsid.script.config.v1+json";

// The empty JSON object that OCI 1.1 names as the config of an artifact
// that needs none.
pub const EMPTY_CONFIG: &[u8] = b"{}";

// What Capsid stores in a registry besides images: a manifest with an
// `artifactType`, a config, and one uncompressed tar layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactKind {
    Bundle,

    Script,
}

impl ArtifactKind {
    pub(crate) fn of(media: &MediaType) -> Option<Self> {
        match media.as_str() {
            BUNDLE_TYPE => Some(Self::Bundle),
            SCRIPT_TYPE => Some(Self::Script),
            _ => None,
        }
    }

    fn artifact_type(self) -> MediaType {
        MediaType::Other(
            match self {
                Self::Bundle => BUNDLE_TYPE,
                Self::Script => SCRIPT_TYPE,
            }
            .to_owned(),
        )
    }

    fn config_media_type(self) -> MediaType {
        match self {
            Self::Bundle => MediaType::EmptyJson,
            Self::Script => MediaType::Other(SCRIPT_CONFIG.to_owned()),
        }
    }

    // The command that pulls this kind, for an image pull that finds one.
    pub(crate) fn command(self) -> &'static str {
        match self {
            Self::Bundle => "capsid bundle pull",
            Self::Script => "capsid script deploy",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Bundle => "bundle",
            Self::Script => "script",
        }
    }

    // The manifest of an artifact of this kind with `config` and the tar
    // `layer`.
    pub fn manifest(
        self,
        config: &[u8],
        layer: &ContentDigest,
        layer_bytes: u64,
    ) -> Result<Vec<u8>> {
        let mut manifest = ImageManifest::new(
            descriptor(
                self.config_media_type(),
                &ContentDigest::of(config),
                len_u64(config.len()),
            )?,
            vec![descriptor(MediaType::ImageLayer, layer, layer_bytes)?],
        );
        manifest.artifact_type = Some(self.artifact_type());
        Ok(json::to_vec(&manifest)?)
    }

    // Checks that a pulled manifest is an artifact of this kind with one tar
    // layer of at most `max_layer_bytes`, and returns its config and layer.
    pub fn check(
        self,
        manifest: &ImageManifest,
        max_layer_bytes: u64,
    ) -> Result<(Descriptor, Descriptor)> {
        let found = manifest.artifact_type.as_ref().and_then(Self::of);
        if found != Some(self) {
            return Err(Error::invalid(format!(
                "the reference is not a Capsid {}{}",
                self.name(),
                match found {
                    Some(other) => format!(
                        "; it is a {}, which {} takes",
                        other.name(),
                        other.command()
                    ),
                    None => String::new(),
                }
            )));
        }

        let [layer] = manifest.layers.as_slice() else {
            return Err(Error::invalid(format!(
                "a Capsid {} has exactly one layer",
                self.name()
            )));
        };
        if manifest.config.media_type != self.config_media_type()
            || layer.media_type != MediaType::ImageLayer
        {
            return Err(Error::invalid(format!(
                "a Capsid {} has a {} config and an uncompressed tar layer",
                self.name(),
                self.config_media_type().as_str()
            )));
        }

        check_descriptor(&manifest.config, MAX_DOCUMENT_BYTES)?;
        check_descriptor(layer, max_layer_bytes)?;
        Ok((manifest.config.clone(), layer.clone()))
    }
}

fn descriptor(media: MediaType, digest: &ContentDigest, bytes: u64) -> Result<Descriptor> {
    Ok(Descriptor::new(
        media,
        digest
            .to_string()
            .parse()
            .map_err(capsid_oci_spec::Error::from)?,
        DescriptorSize::try_from(bytes).map_err(capsid_oci_spec::Error::from)?,
    ))
}

#[cfg(test)]
mod tests {
    use capsid_core::{len_u64, testing::Result};
    use capsid_oci_spec::{
        DescriptorSize,
        image::{Descriptor, ImageManifest, MediaType},
        json,
    };
    use capsid_protocol::ContentDigest;

    use crate::{
        artifact::{ArtifactKind, EMPTY_CONFIG},
        selection::check_manifest,
    };

    const LAYER_BYTES: u64 = 4096;

    fn bundle() -> Result<(ImageManifest, Descriptor)> {
        let layer = ContentDigest::of(b"layer");
        let bytes = ArtifactKind::Bundle.manifest(EMPTY_CONFIG, &layer, LAYER_BYTES)?;
        let descriptor = Descriptor::new(
            MediaType::ImageManifest,
            ContentDigest::of(&bytes).to_string().parse()?,
            DescriptorSize::try_from(len_u64(bytes.len()))?,
        );
        Ok((json::from_slice(&bytes)?, descriptor))
    }

    #[test]
    fn test_a_bundle_manifest_checks_as_a_bundle_with_its_one_layer() -> Result {
        let (manifest, _) = bundle()?;
        assert_eq!(
            manifest.artifact_type,
            Some(ArtifactKind::Bundle.artifact_type())
        );
        assert_eq!(manifest.config.media_type, MediaType::EmptyJson);
        let (config, layer) = ArtifactKind::Bundle.check(&manifest, LAYER_BYTES)?;
        assert_eq!(
            config.digest.to_string(),
            ContentDigest::of(b"{}").to_string()
        );
        assert_eq!(layer.media_type, MediaType::ImageLayer);
        assert_eq!(
            layer.digest.to_string(),
            ContentDigest::of(b"layer").to_string()
        );
        assert!(
            ArtifactKind::Bundle
                .check(&manifest, LAYER_BYTES - 1)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_a_pull_of_the_wrong_kind_names_the_command_that_takes_it() -> Result {
        let (manifest, descriptor) = bundle()?;
        let error = ArtifactKind::Script
            .check(&manifest, LAYER_BYTES)
            .err()
            .ok_or("a bundle checked as a script")?;
        assert!(error.to_string().contains("capsid bundle pull"), "{error}");
        let error = check_manifest(&manifest, &descriptor)
            .err()
            .ok_or("a bundle checked as an image")?;
        assert!(error.to_string().contains("capsid bundle pull"), "{error}");
        Ok(())
    }
}
