use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, ErrorKind, Read, Seek, SeekFrom},
    net::Shutdown,
    path::Path,
    result,
    str::FromStr,
    time::{Duration, SystemTime},
};

use capsid_core::{IgnoreNotFound, files, len_u64, units::MIB};
use capsid_error::{Error, Result};
use capsid_file::{Snapshot, send_with_reply};
use capsid_host::{Entries, STAGING_GRACE, StateRoot};
use capsid_model::{
    AttemptId, RequestId,
    bundle::{Bundle, MAX_BYTES, MAX_ENTRIES, Mount},
};
use capsid_protocol::{
    ContentDigest, DigestError,
    copy::{self, Ack, Action, Response},
    ports, read_frame, write_frame,
};
use capsid_runtime::Channel;

pub const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

// The canonical tar adds a header and padding to every entry, and PAX records
// to long names, so it is longer than the content.
pub const MAX_ARCHIVE_BYTES: u64 = 2 * MAX_BYTES;

pub fn store(root: &StateRoot, id: &ContentDigest, input: &mut impl Read) -> Result<Bundle> {
    let directory = root.bundles();
    files::private_directory(&directory)?;
    let path = root.bundle(id);
    // The content is checked even when the bundle is stored already: an import
    // is what grants a project the bundle, so knowing its digest is not enough.
    let (snapshot, digest) = Snapshot::read_archive(input, &directory)?;
    if digest != *id {
        return Err(Error::invalid("bundle content differs from its identity"));
    }

    if snapshot.size_bytes() > MAX_BYTES || snapshot.tree().entries.len() > MAX_ENTRIES {
        return Err(Error::quota_exceeded(format!(
            "a bundle holds at most {} MiB in {MAX_ENTRIES} entries; put data in a volume",
            MAX_BYTES / MIB
        )));
    }

    if path.is_file() {
        // A repeated push restarts the grace period before a sweep.
        File::options()
            .write(true)
            .open(&path)?
            .set_modified(SystemTime::now())?;
    } else {
        let mut staged = tempfile::NamedTempFile::new_in(&directory)?;
        snapshot.write_archive(staged.as_file_mut())?;
        staged.as_file().sync_all()?;
        staged.persist(&path).map_err(|error| error.error)?;
    }

    describe(id, &path)
}

pub fn read_chunk(
    root: &StateRoot,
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
    file.take(len_u64(limit)).read_to_end(&mut bytes)?;
    Ok(bytes)
}

// Removes stored bundles that nothing references and that are older than
// STAGING_GRACE, and returns how many it removed. A pushed bundle is
// unreferenced until the run that names it is created.
pub fn sweep(root: &StateRoot, referenced: &BTreeSet<ContentDigest>) -> Result<usize> {
    let mut removed = 0;
    for (id, path) in capsid_host::named_entries::<Hex>(&root.bundles(), Entries::Skip)? {
        if referenced.contains(&id.0) || !capsid_host::older_than(&path, STAGING_GRACE)? {
            continue;
        }

        if fs::remove_file(path).ignore_not_found()?.is_some() {
            removed += 1;
        }
    }
    Ok(removed)
}

// A stored bundle's file name: the hex form of its digest.
struct Hex(ContentDigest);

impl FromStr for Hex {
    type Err = DigestError;

    fn from_str(name: &str) -> result::Result<Self, Self::Err> {
        ContentDigest::from_hex(name).map(Self)
    }
}

pub fn remove(root: &StateRoot, id: &ContentDigest) -> Result<()> {
    fs::remove_file(root.bundle(id)).ignore_not_found()?;
    Ok(())
}

pub fn check(root: &StateRoot, mounts: &[Mount]) -> Result<()> {
    for mount in mounts {
        if !root.bundle(&mount.bundle).is_file() {
            return Err(missing(&mount.bundle, ErrorKind::NotFound.into()));
        }
    }
    Ok(())
}

// Uploads a stored bundle through the guest copy port, as the snapshot stream
// the guest reads.
pub fn deliver(
    channel: &Channel,
    attempt: AttemptId,
    root: &StateRoot,
    mount: &Mount,
) -> Result<()> {
    let mut file =
        File::open(root.bundle(&mount.bundle)).map_err(|error| missing(&mount.bundle, error))?;
    let (snapshot, _) = Snapshot::read_archive(&mut file, &root.bundles())?;
    let identity = snapshot.tree().identity()?;
    let request = copy::Request {
        version: capsid_protocol::VERSION,
        attempt_id: attempt,
        request_id: RequestId::new(),
        // The sandbox's writable disk ends with the sandbox, so syncing
        // each delivered file would only slow its start.
        action: Action::Upload {
            path: mount.target.clone().into_bytes(),
            identity: identity.clone(),
            durable: false,
        },
    };
    let mut guest = channel.connect(ports::COPY, copy::DEADLINE)?;
    write_frame(&mut guest, &request)?;
    match read_frame(&mut guest)? {
        Response::Ready => {}
        reply => return Err(refused(mount, reply)),
    }

    let exchange = send_with_reply(
        guest.try_clone()?,
        |sender| snapshot.send(sender),
        // Unblocks the reply read; the copy error is reported.
        |sender| {
            let _ = sender.shutdown(Shutdown::Both);
        },
        || read_frame::<Response>(&mut guest),
    )?;
    let receipt = match exchange.reply? {
        Response::Complete { receipt } => receipt,
        reply => return Err(refused(mount, reply)),
    };
    exchange.sent?;
    if receipt.request_id != request.request_id || receipt.identity != identity {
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

fn describe(id: &ContentDigest, path: &Path) -> Result<Bundle> {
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
            "bundle {id} is not on this node; import it with capsid bundle import"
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
