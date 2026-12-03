use std::{
    fs::{self, File},
    io::{self, ErrorKind, Read, Seek, SeekFrom},
    net::Shutdown,
    path::{Path, PathBuf},
    thread,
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
use cell_vmm::Channel;

use crate::error::{Error, Result};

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
