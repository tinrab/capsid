use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::Duration,
};

use axum::body::Bytes;
use futures_util::{Stream, StreamExt};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use super::{ArtifactCache, ObjectSpec, TransferReceipt, Writer, WriterKind};
use crate::{
    domain::TransferId,
    error::{Error, Result},
    fault,
};

const STALL_TIMEOUT: Duration = Duration::from_secs(10);

enum Destination {
    // The cache already holds the object; the upload is only verified.
    Cached,

    Staged {
        file: tokio::fs::File,
        temporary: PathBuf,
    },
}

// One artifact upload, from its cache writer to a published object.
pub(crate) struct Upload {
    writer: Writer,
    object: ObjectSpec,
    destination: Destination,
}

impl Upload {
    pub(crate) fn reuse(
        cache: &ArtifactCache,
        transfer: TransferId,
        object: &ObjectSpec,
    ) -> Result<Option<Self>> {
        Ok(cache.reuse(transfer, object)?.map(|writer| Self {
            writer,
            object: object.clone(),
            destination: Destination::Cached,
        }))
    }

    pub(crate) fn stage(
        cache: &ArtifactCache,
        root: &Path,
        transfer: TransferId,
        object: &ObjectSpec,
        preallocate: impl FnOnce(&File) -> Result<()>,
    ) -> Result<Self> {
        let writer = cache.reserve(transfer, vec![object.clone()], None, WriterKind::Transfer)?;
        fault::point(root, "upload_reserved", transfer)?;
        let temporary = writer
            .staging()?
            .join(format!("{}.tmp", object.digest.hex()));
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        preallocate(&file)?;
        Ok(Self {
            writer,
            object: object.clone(),
            destination: Destination::Staged {
                file: tokio::fs::File::from_std(file),
                temporary,
            },
        })
    }

    // `held` is released only after publication, even if the caller is cancelled.
    pub(crate) async fn receive<E>(
        mut self,
        mut body: impl Stream<Item = Result<Bytes, E>> + Unpin,
        held: impl Send + 'static,
    ) -> Result<TransferReceipt>
    where
        Error: From<E>,
    {
        let length = self.object.bytes;
        let mut hash = Sha256::new();
        let mut count = 0u64;
        while let Some(chunk) = tokio::time::timeout(STALL_TIMEOUT, body.next())
            .await
            .map_err(|_| Error::timed_out("artifact upload stalled"))?
        {
            let chunk = chunk?;
            count += chunk.len() as u64;
            if count > length {
                return Err(Error::invalid("artifact exceeds declared length"));
            }

            hash.update(&chunk);
            if let Destination::Staged { file, .. } = &mut self.destination {
                file.write_all(&chunk).await?;
            }
        }

        if count != length || format!("{:x}", hash.finalize()) != self.object.digest.hex() {
            return Err(Error::invalid("artifact size or checksum mismatch"));
        }

        let temporary = match self.destination {
            Destination::Cached => None,
            Destination::Staged { file, temporary } => {
                file.sync_all().await?;
                drop(file);
                Some(temporary)
            }
        };
        let Self { writer, object, .. } = self;
        tokio::task::spawn_blocking(move || {
            let _held = held;
            if let Some(temporary) = temporary {
                writer.publish(&object, &temporary)?;
            }
            writer.finish()
        })
        .await?
    }
}
