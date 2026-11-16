mod acquire;
mod controller;

use std::{
    fs::File,
    io,
    path::{Path, PathBuf},
};

use cell_image::MAX_SOURCE_BYTES;
use cell_protocol::{ContentDigest, image::FailureCategory, read_bounded};
use cell_registry::{Credentials, RegistryOptions, RegistryReference};
pub(crate) use controller::Controller;
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::{
    domain::{PendingReason, PreparationId, RequestId, Runtime},
    error::{Error, Result},
    preparation::{Images, PreparationState},
    pruning::Roots,
    secrets::HostKey,
    storage::ObjectSpec,
    store::ControllerStore,
    worker::admission::Reservations,
};

const PLAN_LIMIT: u64 = 40 * 1024 * 1024;
const SOURCE_LIMIT: u64 = MAX_SOURCE_BYTES;
const MAX_ACQUISITIONS: usize = 2;
const MAX_QUEUED: usize = 128;
const MAX_PENDING_EVENTS: usize = 2;
const MAX_ROOT_CERTIFICATES: usize = 16;
const MAX_ROOT_CERTIFICATE_BYTES: u64 = 64 * 1024;

pub(crate) const ACQUISITION_RESERVATION: Reservations = Reservations {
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PullState {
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
        return Err(Error::invalid("at most 16 registry CA files are allowed"));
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

pub(crate) fn registry_login(
    store: &ControllerStore,
    key: Option<&HostKey>,
    reference: &RegistryReference,
) -> io::Result<Option<Credentials>> {
    let Some(key) = key else {
        return Ok(None);
    };
    Ok(store
        .resolve_registry_login(key, reference.registry())?
        .map(|(username, password)| Credentials {
            username,
            password: Zeroizing::new(password.expose().to_vec()),
        }))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub plan: ObjectSpec,

    pub root: ContentDigest,

    pub manifest: ContentDigest,

    pub objects: Vec<ObjectSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullOperation {
    pub request: PullRequest,

    pub state: PullState,

    pub selection: Option<Selection>,

    pub archive: Option<ObjectSpec>,

    pub preparation: Option<PreparationId>,
}

impl PullOperation {
    pub(crate) fn pending(&self) -> bool {
        !matches!(self.state, PullState::Ready | PullState::Failed { .. })
    }
}

pub(crate) fn get(connection: &Connection, id: RequestId) -> io::Result<PullOperation> {
    let record: Option<String> = connection
        .query_row(
            "SELECT record FROM pulls WHERE request=?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .optional()
        .map_err(io::Error::other)?;
    serde_json::from_str(
        &record
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "registry pull not found"))?,
    )
    .map_err(io::Error::other)
}

pub(crate) fn pending_jobs(connection: &Connection) -> io::Result<Vec<PullOperation>> {
    let mut query = connection
        .prepare(
            "SELECT record FROM pulls WHERE json_extract(record,'$.state.kind') NOT
            IN ('ready','failed') ORDER BY rowid",
        )
        .map_err(io::Error::other)?;
    query
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(io::Error::other)?
        .map(|row| serde_json::from_str(&row.map_err(io::Error::other)?).map_err(io::Error::other))
        .collect()
}

pub(crate) fn cache_roots(root: &Path, images: &Images, roots: &mut Roots) -> io::Result<()> {
    let path = root.join("pulls.db");
    if !path.exists() {
        return Ok(());
    }

    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(io::Error::other)?;
    for job in pending_jobs(&connection)?
        .into_iter()
        .filter(PullOperation::pending)
    {
        if let Some(selection) = job.selection {
            roots.objects.insert(selection.plan.digest.hex().to_owned());
            roots.objects.extend(
                selection
                    .objects
                    .into_iter()
                    .map(|object| object.digest.hex().to_owned()),
            );
        }

        if let Some(archive) = job.archive {
            roots.objects.insert(archive.digest.hex().to_owned());
        }
        if let Some(preparation) = job.preparation
            && let PreparationState::Ready { image, .. } = images.get(preparation)?.state
        {
            roots.images.insert(image.id);
        }
    }
    Ok(())
}
