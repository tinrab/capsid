use std::{
    fs::{self, File},
    path::PathBuf,
    time::Duration,
};

use capsid_core::{len_u64, throttle::Every};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{TransferId, image::ObjectSpec};
use capsid_protocol::Hasher;
use futures_util::{Stream, StreamExt};
use hyper::body::Bytes;
use tokio::{fs::File as AsyncFile, io::AsyncWriteExt, task};

use crate::{ArtifactCache, RENEW_INTERVAL, TransferReceipt, Writer, WriterKind};

const STALL_TIMEOUT: Duration = Duration::from_secs(10);

enum UploadTarget {
    // The cache already holds the object; the upload is only verified.
    Cached,

    Staged { file: AsyncFile, temporary: PathBuf },
}

// One artifact upload, from its cache writer to a published object.
pub struct Upload {
    writer: Writer,

    object: ObjectSpec,

    destination: UploadTarget,
}

impl Upload {
    pub fn reuse(
        cache: &ArtifactCache,
        transfer: TransferId,
        object: &ObjectSpec,
    ) -> Result<Option<Self>> {
        Ok(cache.reuse(transfer, object)?.map(|writer| Self {
            writer,
            object: object.clone(),
            destination: UploadTarget::Cached,
        }))
    }

    pub fn stage(
        cache: &ArtifactCache,
        root: &StateRoot,
        transfer: TransferId,
        object: &ObjectSpec,
        preallocate: impl FnOnce(&File) -> Result<()>,
    ) -> Result<Self> {
        let writer = cache.reserve(transfer, vec![object.clone()], None, WriterKind::Transfer)?;
        fault::point(root, "upload_reserved", transfer)?;
        let temporary = writer.staging_file(object)?;
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        preallocate(&file)?;
        Ok(Self {
            writer,
            object: object.clone(),
            destination: UploadTarget::Staged {
                file: AsyncFile::from_std(file),
                temporary,
            },
        })
    }

    // `held` is released only after publication, even if the caller is cancelled.
    pub async fn receive<E>(
        mut self,
        mut body: impl Stream<Item = Result<Bytes, E>> + Unpin,
        held: impl Send + 'static,
    ) -> Result<TransferReceipt>
    where
        Error: From<E>,
    {
        let length = self.object.bytes;
        let mut hasher = Hasher::default();
        let mut count = 0u64;
        let mut renewal = Every::new(RENEW_INTERVAL);
        while let Some(chunk) =
            capsid_host::with_deadline(STALL_TIMEOUT, "artifact upload chunk", body.next()).await?
        {
            let chunk = chunk?;
            count += len_u64(chunk.len());
            if count > length {
                return Err(Error::invalid("artifact exceeds declared length"));
            }

            if renewal.due() {
                task::block_in_place(|| self.writer.renew())?;
            }

            hasher.update(&chunk);
            if let UploadTarget::Staged { file, .. } = &mut self.destination {
                file.write_all(&chunk).await?;
            }
        }

        if count != length || hasher.digest() != self.object.digest {
            return Err(Error::invalid("artifact size or checksum mismatch"));
        }

        let temporary = match self.destination {
            UploadTarget::Cached => None,
            UploadTarget::Staged { file, temporary } => {
                file.sync_all().await?;
                drop(file);
                Some(temporary)
            }
        };
        let Self { writer, object, .. } = self;
        task::spawn_blocking(move || {
            let _held = held;
            if let Some(temporary) = temporary {
                writer.publish(&object, &temporary)?;
            }
            writer.finish()
        })
        .await?
    }
}
