use std::path::PathBuf;

use capsid_core::Scratch;
use capsid_error::{Error, Result};
use capsid_image::{artifact::ArtifactKind, selection::check_descriptor};
use capsid_model::RegistryReference;
use capsid_protocol::ContentDigest;
use capsid_registry::RegistrySession;

use crate::{ApiState, control::registry as control, scratch, sessions::Permit};

// A push under way, which holds one of the daemon's uploads.
pub(crate) struct Push {
    pub session: RegistrySession,

    _permit: Permit,
}

// Opens a push of `what`, such as a bundle, to the reference's tag.
pub(crate) async fn open_push(
    state: &ApiState,
    reference: &RegistryReference,
    what: &str,
) -> Result<Push> {
    if reference.digest().is_some() {
        return Err(Error::invalid(format!(
            "push the {what} to a tag, not a digest"
        )));
    }

    let permit = state.session(&state.uploads, &format!("{what} push"))?;
    let access = state
        .call(control::Access {
            reference: reference.clone(),
        })
        .await?;
    let session = access
        .client
        .push_session(reference.clone(), access.credentials.as_ref())?;
    Ok(Push {
        session,
        _permit: permit,
    })
}

// The one layer of an artifact, downloaded into a directory that goes when
// this is dropped.
pub(crate) struct PulledLayer {
    pub config: Vec<u8>,

    pub digest: ContentDigest,

    pub path: PathBuf,

    pub scratch: Scratch,

    _permit: Permit,
}

pub(crate) async fn pull_layer(
    state: &ApiState,
    reference: RegistryReference,
    kind: ArtifactKind,
    max_bytes: u64,
) -> Result<PulledLayer> {
    let (what, directory) = match kind {
        ArtifactKind::Bundle => ("bundle pull", "bundle-pull"),
        ArtifactKind::Script => ("script pull", "script-pull"),
    };
    let permit = state.session(&state.uploads, what)?;
    let access = state
        .call(control::Access {
            reference: reference.clone(),
        })
        .await?;
    let mut session = access
        .client
        .session(reference, access.credentials.as_ref())?;
    let artifact = session.resolve_artifact(kind, max_bytes).await?;
    let digest = check_descriptor(&artifact.layer, max_bytes)?;
    let scratch = scratch::create(&state.root, directory)?;
    let path = scratch.path().join("layer.tar");
    session.download(&artifact.layer, &path).await?;
    Ok(PulledLayer {
        config: artifact.config,
        digest,
        path,
        scratch,
        _permit: permit,
    })
}
