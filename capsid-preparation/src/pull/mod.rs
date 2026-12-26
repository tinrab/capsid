mod acquire;
mod controller;

use std::{fs::File, io, path::PathBuf};

use capsid_artifact::Roots;
use capsid_core::units::{GIB, KIB, MIB};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_image_catalog::PullJournal;
use capsid_model::{
    ProjectId, RegistryReference, RequestId,
    image::{State as PreparationState, pull::PullOperation},
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::read_bounded;
use capsid_registry::{Credentials, RegistryOptions};
use capsid_store::ControllerStore;
use zeroize::Zeroizing;

pub use controller::{AcquisitionAdmission, Launch, Puller};

use crate::Controller;

const PLAN_LIMIT: u64 = 40 * MIB;

const MAX_ACQUISITIONS: usize = 2;

const MAX_QUEUED: u64 = 128;

const MAX_PENDING_EVENTS: usize = 2;

const MAX_ROOT_CERTIFICATES: usize = 16;

const MAX_ROOT_CERTIFICATE_BYTES: u64 = 64 * KIB;

// What a pull may take before its image is known; a larger image is checked
// against the free disk once it is.
pub const ACQUISITION_RESERVATION: Reservations = Reservations {
    memory_mib: 256,
    burst_mib: 0,
    disk_bytes: 16 * GIB,
};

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
    keyring: &Keyring,
    project: ProjectId,
    reference: &RegistryReference,
) -> Result<Option<Credentials>> {
    Ok(store
        .resolve_registry_login(keyring, project, reference.registry())?
        .map(|(username, password)| Credentials {
            username,
            password: Zeroizing::new(password.expose().to_vec()),
        }))
}

pub fn find(journal: &PullJournal, id: RequestId) -> Result<PullOperation> {
    journal
        .get_pull(id)?
        .ok_or_else(|| Error::not_found("registry pull not found"))
}

// Adds the plans, objects, archives, and images that unfinished pulls hold.
pub(crate) fn protect(root: &StateRoot, images: &Controller, roots: &mut Roots) -> Result<()> {
    let Some(journal) = PullJournal::open_existing(root)? else {
        return Ok(());
    };
    for job in journal
        .list_pending_pulls::<PullOperation>()?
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
