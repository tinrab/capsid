use std::path::Path;

use capsid_image::{
    artifact::ArtifactKind,
    selection::{Document, check_descriptor},
};
use capsid_oci_spec::{
    image::{Descriptor, ImageManifest, MediaType},
    json,
};
use capsid_protocol::ContentDigest;

use crate::{Error, RegistrySession, Result, transport::Endpoint};

#[derive(Debug, Clone)]
pub struct ResolvedArtifact {
    pub manifest: ContentDigest,

    pub config: Vec<u8>,

    pub layer: Descriptor,
}

impl RegistrySession {
    // Fetches the manifest and config of an artifact of `kind`; the caller
    // downloads its one layer.
    pub async fn resolve_artifact(
        &mut self,
        kind: ArtifactKind,
        max_layer_bytes: u64,
    ) -> Result<ResolvedArtifact> {
        self.begin(0);
        let root = self.fetch_root().await?;
        if Document::of(&root.descriptor.media_type) != Some(Document::Manifest) {
            return Err(Error::invalid(
                "a Capsid artifact reference names a manifest, not an index",
            ));
        }

        let manifest: ImageManifest =
            json::from_slice(&root.bytes).map_err(capsid_image::Error::from)?;
        let (config, layer) = kind.check(&manifest, max_layer_bytes)?;
        let config = self.metadata(Endpoint::Blobs, &config).await?.bytes;
        Ok(ResolvedArtifact {
            manifest: check_descriptor(&root.descriptor, u64::MAX)?,
            config,
            layer,
        })
    }

    // Pushes an artifact of `kind` under the session reference's tag and
    // returns its manifest's digest.
    pub async fn push_artifact(
        &mut self,
        kind: ArtifactKind,
        config: &[u8],
        layer: &Path,
        layer_digest: &ContentDigest,
        layer_bytes: u64,
    ) -> Result<ContentDigest> {
        self.push_blob_bytes(&ContentDigest::of(config), config)
            .await?;
        self.push_blob(layer_digest, layer, layer_bytes).await?;
        let manifest = kind.manifest(config, layer_digest, layer_bytes)?;
        self.push_manifest(&manifest, &MediaType::ImageManifest)
            .await
    }
}
