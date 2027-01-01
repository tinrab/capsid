use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use capsid_core::{
    IgnoreNotFound, Scratch, frame,
    sync::lock,
    units::{MIB, bytes_usize},
};
use openraft::SnapshotMeta;
use tokio::{fs::File as AsyncFile, io::AsyncWriteExt};

use crate::{BasicNode, Error, MemberId, Result};

type Meta = SnapshotMeta<MemberId, BasicNode>;

const MAX_META_BYTES: usize = bytes_usize(16 * MIB);

#[derive(Clone)]
pub(crate) struct Files {
    current: PathBuf,

    receiving: Arc<Mutex<Option<Scratch>>>,
}

impl Files {
    pub(crate) fn new(log: &Path) -> Self {
        let mut name = log.as_os_str().to_owned();
        name.push(".snapshot");
        Self {
            current: PathBuf::from(name),
            receiving: Arc::default(),
        }
    }

    // Gives the member of `other` the same snapshot, if there is one.
    pub(crate) fn link(&self, other: &Self) -> Result<()> {
        fs::hard_link(&self.current, &other.current).ignore_not_found()?;
        Ok(())
    }

    fn partial(&self) -> Scratch {
        let mut name = self.current.as_os_str().to_owned();
        name.push(format!(".{}.partial", unique()));
        Scratch::new(name)
    }

    pub(crate) fn clean(&self) -> Result<()> {
        remove_beside(&self.current, ".")
    }

    pub(crate) fn build(
        &self,
        meta: &Meta,
        payload: impl FnOnce(&mut File) -> Result<()>,
    ) -> Result<AsyncFile> {
        let partial = self.partial();
        let mut file = File::create_new(partial.path())?;
        write_meta(&mut file, meta)?;
        payload(&mut file)?;
        self.publish(partial, file)
    }

    pub(crate) fn receive(&self) -> Result<AsyncFile> {
        let partial = self.partial();
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(partial.path())?;
        // Dropping the previous transfer's partial file removes it.
        let previous = lock(&self.receiving).replace(partial);
        drop(previous);
        Ok(AsyncFile::from_std(file))
    }

    pub(crate) async fn install(&self, meta: &Meta, mut file: AsyncFile) -> Result<File> {
        // Writes to a tokio file may still be in flight.
        file.flush().await?;
        let mut file = file.into_std().await;
        let partial = lock(&self.receiving)
            .take()
            .ok_or_else(|| Error::corrupt("invalid snapshot: no snapshot is being received"))?;
        file.seek(SeekFrom::Start(0))?;
        let received = read_meta(&mut file)?;
        if received.snapshot_id != meta.snapshot_id || received.last_log_id != meta.last_log_id {
            return Err(Error::corrupt(
                "invalid snapshot: received snapshot differs from its metadata",
            ));
        }

        // The data normally arrives in the partial file this member handed
        // out; any other file is copied into it.
        let ours = fs::metadata(partial.path())?;
        let theirs = file.metadata()?;
        let file = if (ours.dev(), ours.ino()) == (theirs.dev(), theirs.ino()) {
            file
        } else {
            file.seek(SeekFrom::Start(0))?;
            let mut copy = File::options()
                .write(true)
                .truncate(true)
                .open(partial.path())?;
            io::copy(&mut file, &mut copy)?;
            copy
        };
        self.publish(partial, file)?;
        let mut file = File::open(&self.current)?;
        read_meta(&mut file)?;
        Ok(file)
    }

    fn publish(&self, partial: Scratch, file: File) -> Result<AsyncFile> {
        file.sync_all()?;
        drop(file);
        partial.persist(&self.current)?;
        if let Some(directory) = self.current.parent() {
            File::open(directory)?.sync_all()?;
        }
        Ok(AsyncFile::from_std(File::open(&self.current)?))
    }

    pub(crate) fn current(&self) -> Result<Option<(Meta, File)>> {
        let Some(mut file) = File::open(&self.current).ignore_not_found()? else {
            return Ok(None);
        };
        let meta = read_meta(&mut file)?;
        file.seek(SeekFrom::Start(0))?;
        Ok(Some((meta, file)))
    }
}

// Removes the files that a crash left beside `path`: those whose names go on
// from its own with `suffix`.
pub(crate) fn remove_beside(path: &Path, suffix: &str) -> Result<()> {
    let (Some(directory), Some(name)) = (path.parent(), path.file_name()) else {
        return Ok(());
    };
    let mut prefix = name.to_owned();
    prefix.push(suffix);
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        if name
            .as_encoded_bytes()
            .starts_with(prefix.as_encoded_bytes())
        {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

fn write_meta(file: &mut File, meta: &Meta) -> Result<()> {
    frame::write_prefixed(file, &serde_json::to_vec(meta)?, MAX_META_BYTES)?;
    Ok(())
}

pub(crate) fn read_meta(file: &mut impl Read) -> Result<Meta> {
    let meta = frame::read_prefixed(file, MAX_META_BYTES)?;
    Ok(serde_json::from_slice(&meta)?)
}

pub(crate) fn unique() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos())
}
