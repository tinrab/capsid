use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, ErrorKind, Read, Seek, SeekFrom},
    net::Shutdown,
    path::{Path, PathBuf},
    thread,
    time::{Duration, SystemTime},
};

use cell_files::Snapshot;
use cell_host::StateLayout;
use cell_model::{
    AttemptId, RequestId,
    bundle::{Bundle, MAX_BYTES, MAX_ENTRIES, Mount},
};
use cell_protocol::{
    ContentDigest,
    copy::{self, Ack, Action, Response},
    ports, read_frame, write_frame,
};
use cell_store::ControllerStore;
use cell_vmm::Channel;

use crate::error::{Error, Result};

// A pushed bundle is unreferenced until the run that names it is created.
pub(crate) const SWEEP_GRACE: Duration = Duration::from_secs(600);

pub(crate) const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) fn store(root: &Path, id: &ContentDigest, input: &mut impl Read) -> Result<Bundle> {
    let directory = root.bundles();
    cell_host::private_directory(&directory)?;
    let path = root.bundle(id);
    if !path.is_file() {
        let snapshot = Snapshot::receive(input, &directory)?;
        if snapshot.tree().identity()? != *id {
            return Err(Error::invalid("bundle content differs from its identity"));
        }

        if snapshot.size_bytes() > MAX_BYTES || snapshot.tree().entries.len() > MAX_ENTRIES {
            return Err(Error::quota(
                "a bundle holds at most 64 MiB in 4096 entries; put data in a volume",
            ));
        }

        let mut staged = tempfile::NamedTempFile::new_in(&directory)?;
        snapshot.send(staged.as_file_mut())?;
        staged.as_file().sync_all()?;
        staged.persist(&path).map_err(|error| error.error)?;
    } else {
        // A repeated push restarts the grace period before a sweep.
        File::options()
            .write(true)
            .open(&path)?
            .set_modified(SystemTime::now())?;
    }

    describe(id, &path)
}

pub(crate) fn list(root: &Path) -> Result<Vec<Bundle>> {
    let entries = match fs::read_dir(root.bundles()) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut bundles = Vec::new();
    for entry in entries {
        let entry = entry?;
        // Staging files and receive scratch directories share the directory.
        let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|name| ContentDigest::from_hex(name).ok())
        else {
            continue;
        };
        bundles.push(describe(&id, &entry.path())?);
    }

    bundles.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(bundles)
}

// The stored stream frames every entry, so it is longer than the content.
pub(crate) const MAX_STREAM_BYTES: u64 = 2 * MAX_BYTES;

pub(crate) fn read_chunk(
    root: &Path,
    id: &ContentDigest,
    offset: u64,
    limit: usize,
) -> Result<Vec<u8>> {
    let mut file = File::open(root.bundle(id)).map_err(|error| missing(id, error))?;
    if offset > file.metadata()?.len() {
        return Err(Error::invalid("bundle offset exceeds its stream"));
    }

    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::with_capacity(limit);
    file.take(limit as u64).read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub(crate) fn controller_references(store: &ControllerStore) -> Result<BTreeSet<ContentDigest>> {
    let mut referenced = BTreeSet::new();
    for instance in store.list_instances()? {
        referenced.extend(instance.spec.bundles.into_iter().map(|mount| mount.bundle));
    }

    for run in store.list_pending_runs()? {
        referenced.extend(run.run.launch.bundles.into_iter().map(|mount| mount.bundle));
    }

    for workload in store.list_workloads()? {
        for revision in store.list_workload_revisions(&workload.id.to_string())? {
            referenced.extend(
                revision
                    .spec
                    .launch
                    .bundles
                    .into_iter()
                    .map(|mount| mount.bundle),
            );
        }
    }
    Ok(referenced)
}

// Removes stored bundles that nothing references and that are older than the
// grace period, and returns how many it removed.
pub(crate) fn sweep(root: &Path, referenced: &BTreeSet<ContentDigest>) -> Result<usize> {
    let entries = match fs::read_dir(root.bundles()) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let cutoff = SystemTime::now()
        .checked_sub(SWEEP_GRACE)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let mut removed = 0;
    for entry in entries {
        let entry = entry?;
        let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|name| ContentDigest::from_hex(name).ok())
        else {
            continue;
        };
        if referenced.contains(&id) || entry.metadata()?.modified()? > cutoff {
            continue;
        }

        match fs::remove_file(entry.path()) {
            Ok(()) => removed += 1,
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(removed)
}

pub(crate) fn remove(root: &Path, id: &ContentDigest) -> Result<()> {
    fs::remove_file(root.bundle(id)).map_err(|error| missing(id, error))
}

pub(crate) fn check(root: &Path, mounts: &[Mount]) -> Result<()> {
    for mount in mounts {
        if !root.bundle(&mount.bundle).is_file() {
            return Err(missing(&mount.bundle, ErrorKind::NotFound.into()));
        }
    }
    Ok(())
}

// Uploads a stored bundle through the guest copy port. The stored file is the
// snapshot stream the guest expects, verified when it was stored.
pub(crate) fn deliver(
    channel: &Channel,
    attempt: AttemptId,
    root: &Path,
    mount: &Mount,
) -> Result<()> {
    let mut file =
        File::open(root.bundle(&mount.bundle)).map_err(|error| missing(&mount.bundle, error))?;
    let request = copy::Request {
        version: cell_protocol::VERSION,
        attempt_id: attempt,
        request_id: RequestId::new(),
        // The sandbox's writable disk ends with the sandbox, so syncing
        // each delivered file would only slow its start.
        action: Action::Upload {
            path: mount.target.clone().into_bytes(),
            identity: mount.bundle.clone(),
            durable: false,
        },
    };
    let mut guest = channel.connect(ports::COPY, copy::DEADLINE)?;
    write_frame(&mut guest, &request)?;
    match read_frame(&mut guest)? {
        Response::Ready => {}
        reply => return Err(refused(mount, reply)),
    }

    let mut sender = guest.try_clone()?;
    let (sent, reply) = thread::scope(|scope| {
        let sending = scope.spawn(|| {
            let result = io::copy(&mut file, &mut sender);
            if result.is_err() {
                let _ = sender.shutdown(Shutdown::Both);
            }
            result
        });
        let reply = read_frame::<Response>(&mut guest);
        (sending.join(), reply)
    });
    let receipt = match reply? {
        Response::Complete { receipt } => receipt,
        reply => return Err(refused(mount, reply)),
    };
    sent.map_err(|_| Error::internal("bundle sender stopped"))??;
    if receipt.request_id != request.request_id || receipt.identity != mount.bundle {
        return Err(Error::internal(
            "guest receipt differs from the delivered bundle",
        ));
    }

    write_frame(
        &mut guest,
        &Ack {
            request_id: receipt.request_id,
        },
    )?;
    Ok(())
}

fn describe(id: &ContentDigest, path: &PathBuf) -> Result<Bundle> {
    Ok(Bundle {
        id: id.clone(),
        size_bytes: fs::metadata(path)
            .map_err(|error| missing(id, error))?
            .len(),
    })
}

fn missing(id: &ContentDigest, error: io::Error) -> Error {
    if error.kind() == ErrorKind::NotFound {
        Error::not_found(format!(
            "bundle {id} is not on this node; push it with cell bundle push"
        ))
    } else {
        error.into()
    }
}

fn refused(mount: &Mount, reply: Response) -> Error {
    match reply {
        Response::Rejected { message } | Response::Uncertain { message } => {
            Error::conflict(format!(
                "guest refused bundle {} at {} (its parent directory must exist in the image): \
                 {message}",
                mount.bundle, mount.target
            ))
        }
        Response::Ready | Response::Complete { .. } => {
            Error::internal("guest sent an out-of-order bundle reply")
        }
    }
}

#[cfg(test)]
mod tests;
