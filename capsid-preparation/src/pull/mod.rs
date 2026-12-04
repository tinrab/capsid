mod acquire;
mod controller;

use std::{
    fs::File,
    io,
    path::{Path, PathBuf},
};

use capsid_artifact::{ObjectSpec, Roots};
use capsid_error::{Error, Result};
use capsid_host::secret::HostKey;
use capsid_image::MAX_SOURCE_BYTES;
use capsid_image_catalog::PullJournal;
use capsid_model::{
    MIB, PendingReason, PreparationId, ProjectId, RegistryReference, RequestId, Runtime,
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::{ContentDigest, image::FailureCategory, read_bounded};
use capsid_registry::{Credentials, RegistryOptions};
use capsid_store::ControllerStore;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

pub use controller::{AcquisitionAdmission, Launch, Puller};

use crate::{Controller, State as PreparationState};

const PLAN_LIMIT: u64 = 40 * MIB;

const SOURCE_LIMIT: u64 = MAX_SOURCE_BYTES;

const MAX_ACQUISITIONS: usize = 2;

const MAX_QUEUED: usize = 128;

const MAX_PENDING_EVENTS: usize = 2;

const MAX_ROOT_CERTIFICATES: usize = 16;

const MAX_ROOT_CERTIFICATE_BYTES: u64 = 64 * 1024;

pub const ACQUISITION_RESERVATION: Reservations = Reservations {
    memory_mib: 256,
    disk_bytes: 4 * SOURCE_LIMIT,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullRequest {
    pub request_id: RequestId,

    pub reference: RegistryReference,

    #[serde(default)]
    pub runtime: Runtime,

    // The daemon sets this from the caller; a client's value is replaced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    Queued {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<PendingReason>,
    },

    Resolving,

    Transferring,

    Preparing,

    Ready,

    Failed {
        reason: String,

        category: FailureCategory,
    },
}

pub fn registry_options(
    insecure_registries: Vec<String>,
    root_certificates: &[PathBuf],
) -> Result<RegistryOptions> {
    if root_certificates.len() > MAX_ROOT_CERTIFICATES {
        return Err(Error::invalid(format!(
            "at most {MAX_ROOT_CERTIFICATES} registry CA files are allowed"
        )));
    }

    let root_certificates = root_certificates
        .iter()
        .map(|path| read_bounded(File::open(path)?, MAX_ROOT_CERTIFICATE_BYTES))
        .collect::<io::Result<_>>()?;
    Ok(RegistryOptions {
        insecure_registries: insecure_registries.into_iter().collect(),
        root_certificates,
        ..RegistryOptions::default()
    })
}

pub fn registry_login(
    store: &ControllerStore,
    key: Option<&HostKey>,
    project: ProjectId,
    reference: &RegistryReference,
) -> Result<Option<Credentials>> {
    let Some(key) = key else {
        return Ok(None);
    };
    Ok(store
        .resolve_registry_login(key, project, reference.registry())?
        .map(|(username, password)| Credentials {
            username,
            password: Zeroizing::new(password.expose().to_vec()),
        }))
}

// The registry objects a pull resolved and pinned before transferring them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pinned {
    pub plan: ObjectSpec,

    pub root: ContentDigest,

    pub manifest: ContentDigest,

    pub objects: Vec<ObjectSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullOperation {
    pub request: PullRequest,

    pub state: State,

    pub selection: Option<Pinned>,

    pub archive: Option<ObjectSpec>,

    pub preparation: Option<PreparationId>,
}

impl PullOperation {
    pub fn pending(&self) -> bool {
        !matches!(self.state, State::Ready | State::Failed { .. })
    }
}

pub fn find(journal: &PullJournal, id: RequestId) -> Result<PullOperation> {
    journal
        .get(id)?
        .ok_or_else(|| Error::not_found("registry pull not found"))
}

// Adds the plans, objects, archives, and images that unfinished pulls hold.
pub(crate) fn protect(root: &Path, images: &Controller, roots: &mut Roots) -> Result<()> {
    let Some(journal) = PullJournal::open_existing(root)? else {
        return Ok(());
    };
    for job in journal
        .pending::<PullOperation>()?
        .into_iter()
        .filter(PullOperation::pending)
    {
        if let Some(selection) = job.selection {
            roots.objects.insert(selection.plan.digest);
            roots
                .objects
                .extend(selection.objects.into_iter().map(|object| object.digest));
        }

        if let Some(archive) = job.archive {
            roots.objects.insert(archive.digest);
        }
        if let Some(preparation) = job.preparation
            && let PreparationState::Ready { image, .. } = images.find(preparation)?.state
        {
            roots.images.insert(image.id);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
