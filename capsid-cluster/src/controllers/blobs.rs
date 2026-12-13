use std::time::{Duration, Instant};

use capsid_artifact::blob::Blobs;
use capsid_authority::Authority;
use capsid_cluster_protocol::{CHUNK_BYTES, Route};
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::Identity;
use capsid_model::{ProjectId, bucket::Piece};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
use futures_util::future;
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::controllers::{ControllerConnections, artifacts::Fetch, controller_address};

// What one request copies at most, so that it answers well within a
// controller request's deadline; the sender asks again.
pub const SLICE: Duration = Duration::from_secs(5);

// The wait for a majority: this long, and a second for each `RATE` bytes.
const BASE_WAIT: Duration = Duration::from_secs(60);

const RATE: u64 = 4 * MIB;

// Asks a controller to hold a blob of a project, copied from `from`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hold {
    pub project: ProjectId,

    pub digest: ContentDigest,

    pub bytes: u64,

    pub from: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Holding {
    pub held: bool,
}

// A blob of a project, by its digest and size.
#[derive(Debug, Clone, Copy)]
pub struct Blob<'a> {
    pub project: ProjectId,

    pub digest: &'a ContentDigest,

    pub bytes: u64,
}

pub async fn blocking<T: Send + 'static>(
    root: &StateRoot,
    project: ProjectId,
    operation: impl FnOnce(&Blobs) -> Result<T> + Send + 'static,
) -> Result<T> {
    let blobs = Blobs::of(root, project);
    task::spawn_blocking(move || operation(&blobs)).await?
}

async fn touch(root: &StateRoot, blob: Blob<'_>) -> Result<bool> {
    let digest = blob.digest.clone();
    blocking(root, blob.project, move |blobs| blobs.touch(&digest)).await
}

// Copies the blob from `peer` until it is here or `until` passes. Returns
// whether it is here.
async fn copy(
    root: &StateRoot,
    connections: &ControllerConnections,
    identity: &Identity,
    peer: &str,
    blob: Blob<'_>,
    until: Option<Instant>,
) -> Result<bool> {
    let Blob {
        project,
        digest,
        bytes,
    } = blob;
    let offset = {
        let digest = digest.clone();
        blocking(root, project, move |blobs| blobs.held(&digest, bytes)).await?
    };
    let mut piece = Piece {
        digest: digest.clone(),
        bytes,
        offset,
    };
    let address = controller_address(peer)?;
    loop {
        if piece.offset >= bytes && Blobs::of(root, project).holds(digest) {
            return Ok(true);
        }

        if until.is_some_and(|until| Instant::now() >= until) {
            return Ok(false);
        }

        let data = if piece.offset < bytes {
            let fetch = Fetch::Blob {
                project,
                digest: digest.clone(),
                offset: piece.offset,
            };
            let data = connections
                .request(identity, address, Route::ControllerArtifact, &fetch)
                .await?;
            if data.is_empty() {
                return Err(Error::invalid(format!(
                    "blob {digest} on {peer} is shorter than its objects say"
                )));
            }
            data
        } else {
            Vec::new()
        };
        let step = piece.clone();
        piece.offset = blocking(root, project, move |blobs| blobs.receive(&step, &data)).await?;
    }
}

// Serves a request to hold a blob: touches it when it is here, or copies a
// slice of it from the controller that asks.
pub async fn hold(
    root: &StateRoot,
    connections: &ControllerConnections,
    identity: &Identity,
    hold: &Hold,
) -> Result<Holding> {
    let blob = Blob {
        project: hold.project,
        digest: &hold.digest,
        bytes: hold.bytes,
    };
    if touch(root, blob).await? {
        return Ok(Holding { held: true });
    }

    let until = Instant::now() + SLICE;
    let held = copy(root, connections, identity, &hold.from, blob, Some(until)).await?;
    Ok(Holding { held })
}

async fn peers(authority: &Authority) -> Result<(Vec<String>, Option<String>)> {
    let authority = authority.clone();
    task::spawn_blocking(move || -> Result<_> {
        let store = ControllerStore::open(&authority)?;
        Ok((store.peer_addresses(), store.own_address()))
    })
    .await?
}

// Asks every other controller once to hold a blob this one has. Returns
// whether a majority, this one included, holds it now.
pub async fn spread(
    root: &StateRoot,
    authority: &Authority,
    connections: &ControllerConnections,
    blob: Blob<'_>,
) -> Result<bool> {
    if !touch(root, blob).await? {
        return Err(Error::not_found(format!(
            "blob {} is not on this controller; send it again",
            blob.digest
        )));
    }

    let (peers, own) = peers(authority).await?;
    let needed = peers.len().div_ceil(2);
    if needed == 0 {
        return Ok(true);
    }

    let from = own.ok_or_else(|| Error::busy("this controller's address is unknown"))?;
    let identity = Identity::load(root)?;
    let hold = Hold {
        project: blob.project,
        digest: blob.digest.clone(),
        bytes: blob.bytes,
        from,
    };
    let answers = future::join_all(peers.iter().map(|peer| {
        let (identity, hold) = (&identity, &hold);
        async move {
            let address = controller_address(peer)?;
            let reply = connections
                .request(identity, address, Route::ControllerBlob, hold)
                .await?;
            Ok::<Holding, Error>(serde_json::from_slice(&reply)?)
        }
    }))
    .await;
    let held = answers
        .into_iter()
        .filter(|answer| answer.as_ref().is_ok_and(|holding| holding.held))
        .count();
    Ok(held >= needed)
}

// Waits until a majority of controllers holds a blob this one has, for a
// time that grows with its size.
pub async fn replicate(
    root: &StateRoot,
    authority: &Authority,
    connections: &ControllerConnections,
    blob: Blob<'_>,
) -> Result<()> {
    let deadline = Instant::now() + BASE_WAIT + Duration::from_secs(blob.bytes / RATE);
    loop {
        if spread(root, authority, connections, blob).await? {
            return Ok(());
        }

        if Instant::now() >= deadline {
            return Err(Error::timed_out(
                "a majority of controllers did not take the object in time; send it again",
            ));
        }
    }
}

// Copies a whole blob from `peer`.
pub(crate) async fn copy_from(
    root: &StateRoot,
    connections: &ControllerConnections,
    identity: &Identity,
    peer: &str,
    blob: Blob<'_>,
) -> Result<()> {
    copy(root, connections, identity, peer, blob, None).await?;
    Ok(())
}

// Copies a blob that an object names from a peer that has it, so this
// controller can serve it, until `until` passes. Returns whether it is here.
pub async fn obtain(
    root: &StateRoot,
    authority: &Authority,
    connections: &ControllerConnections,
    blob: Blob<'_>,
    until: Option<Instant>,
) -> Result<bool> {
    if Blobs::of(root, blob.project).holds(blob.digest) {
        return Ok(true);
    }

    let (peers, _) = peers(authority).await?;
    let identity = Identity::load(root)?;
    let mut last = None;
    for peer in &peers {
        match copy(root, connections, &identity, peer, blob, until).await {
            Ok(held) => return Ok(held),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| {
        Error::not_found(format!("no controller holds blob {}", blob.digest))
    }))
}

// A piece of a blob this controller holds.
pub fn read(
    root: &StateRoot,
    project: ProjectId,
    digest: &ContentDigest,
    offset: u64,
) -> Result<Vec<u8>> {
    Blobs::of(root, project).read(digest, offset, CHUNK_BYTES)
}
