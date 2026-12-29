use std::{fs, path::PathBuf, time::Duration};

use capsid_core::{IgnoreNotFound, files, len_u64};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{ProjectId, image::ObjectSpec};
use capsid_protocol::Hasher;
use futures_util::{Stream, StreamExt};
use hyper::body::Bytes;
use tokio::{fs::File, io::AsyncWriteExt, task};
use uuid::Uuid;

use crate::ensure_room;

const STALL_TIMEOUT: Duration = Duration::from_secs(10);

// How long an uploaded archive waits for the request that names it.
const IMPORT_GRACE: Duration = Duration::from_hours(1);

// A file on its way in, which goes unless it got its name.
struct Unfinished(PathBuf);

impl Drop for Unfinished {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

// Stores an archive that somebody sends for an import into their project.
pub async fn receive_import<E>(
    root: &StateRoot,
    project: ProjectId,
    archive: &ObjectSpec,
    mut body: impl Stream<Item = Result<Bytes, E>> + Unpin,
) -> Result<()>
where
    Error: From<E>,
{
    let target = root.import(project, &archive.digest);
    let directory = root.imports().join(project.to_string());
    files::private_directory(&root.imports())?;
    files::private_directory(&directory)?;
    ensure_room(&directory, archive.bytes)?;
    let temporary = Unfinished(directory.join(Uuid::new_v4().to_string()));
    let mut file = File::from_std(capsid_host::create_private(&temporary.0)?);
    let mut hasher = Hasher::default();
    let mut count = 0u64;
    while let Some(chunk) =
        capsid_host::with_deadline(STALL_TIMEOUT, "archive upload", body.next()).await?
    {
        let chunk = chunk?;
        count += len_u64(chunk.len());
        if count > archive.bytes {
            return Err(Error::invalid("the archive is longer than it says"));
        }

        hasher.update(&chunk);
        file.write_all(&chunk).await?;
    }

    if count != archive.bytes || hasher.digest() != archive.digest {
        return Err(Error::invalid(
            "the archive differs from its size or digest",
        ));
    }

    file.sync_all().await?;
    task::spawn_blocking(move || Ok(capsid_host::rename_durable(&temporary.0, &target)?)).await?
}

// Removes the archives that no request took in time.
pub fn sweep_imports(root: &StateRoot) -> Result<()> {
    for directory in capsid_host::sorted_entries(&root.imports())? {
        for path in capsid_host::sorted_entries(&directory)? {
            if capsid_host::older_than(&path, IMPORT_GRACE)? {
                fs::remove_file(&path).ignore_not_found()?;
            }
        }
    }
    Ok(())
}
