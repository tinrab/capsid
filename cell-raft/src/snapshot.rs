//! The member's latest snapshot, as one file beside its log.
//!
//! A snapshot file starts with its metadata, so publishing one is a single
//! rename. Building and receiving write a partial file first; nothing holds a
//! whole snapshot in memory.

use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use openraft::SnapshotMeta;
use tokio::io::AsyncWriteExt;

use crate::{BasicNode, NodeId};

type Meta = SnapshotMeta<NodeId, BasicNode>;

/// Upper bound for the metadata header.
const META_LIMIT: u32 = 16 * 1024 * 1024;

/// Snapshot files of one member.
#[derive(Clone)]
pub(crate) struct Files {
    current: PathBuf,
    /// The partial file a leader is sending, until it is installed.
    receiving: Arc<Mutex<Option<PathBuf>>>,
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

    fn partial(&self) -> PathBuf {
        let mut name = self.current.as_os_str().to_owned();
        name.push(format!(".{}.partial", unique()));
        PathBuf::from(name)
    }

    /// Remove partial files left by an interrupted build or transfer.
    pub(crate) fn clean(&self) -> io::Result<()> {
        let (Some(directory), Some(name)) = (self.current.parent(), self.current.file_name())
        else {
            return Ok(());
        };
        let prefix = format!("{}.", name.to_string_lossy());
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let file = entry.file_name();
            let file = file.to_string_lossy();
            if file.starts_with(&prefix) && file.ends_with(".partial") {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }

    /// Write a new snapshot: its metadata, then `payload`'s bytes. The file
    /// becomes current only once complete.
    pub(crate) fn build(
        &self,
        meta: &Meta,
        payload: impl FnOnce(&mut File) -> io::Result<()>,
    ) -> io::Result<tokio::fs::File> {
        let partial = self.partial();
        let result = (|| {
            let mut file = File::create_new(&partial)?;
            write_meta(&mut file, meta)?;
            payload(&mut file)?;
            self.publish(&partial, file)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&partial);
        }
        result
    }

    /// An empty partial file for a snapshot a leader is about to send.
    pub(crate) fn receive(&self) -> io::Result<tokio::fs::File> {
        let partial = self.partial();
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&partial)?;
        let previous = self
            .receiving
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .replace(partial);
        if let Some(previous) = previous {
            let _ = fs::remove_file(previous);
        }
        Ok(tokio::fs::File::from_std(file))
    }

    /// Make a received snapshot current and return it, positioned after its
    /// metadata, which must match `meta`.
    pub(crate) async fn install(&self, meta: &Meta, mut file: tokio::fs::File) -> io::Result<File> {
        // Writes to a tokio file may still be in flight.
        file.flush().await?;
        let file = file.into_std().await;
        let partial = self
            .receiving
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .ok_or_else(|| io::Error::other("no snapshot is being received"))?;
        let result = (|| {
            let mut file = file;
            file.seek(SeekFrom::Start(0))?;
            let received = read_meta(&mut file)?;
            if received.snapshot_id != meta.snapshot_id || received.last_log_id != meta.last_log_id
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "received snapshot differs from its metadata",
                ));
            }
            // The data normally arrives in the partial file this member handed
            // out; any other file is copied into it.
            let ours = fs::metadata(&partial)?;
            let theirs = file.metadata()?;
            let file = if (ours.dev(), ours.ino()) == (theirs.dev(), theirs.ino()) {
                file
            } else {
                file.seek(SeekFrom::Start(0))?;
                let mut copy = File::options().write(true).truncate(true).open(&partial)?;
                io::copy(&mut file, &mut copy)?;
                copy
            };
            self.publish(&partial, file)?;
            let mut file = File::open(&self.current)?;
            read_meta(&mut file)?;
            Ok(file)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&partial);
        }
        result
    }

    fn publish(&self, partial: &Path, file: File) -> io::Result<tokio::fs::File> {
        file.sync_all()?;
        drop(file);
        fs::rename(partial, &self.current)?;
        if let Some(directory) = self.current.parent() {
            File::open(directory)?.sync_all()?;
        }
        Ok(tokio::fs::File::from_std(File::open(&self.current)?))
    }

    /// The current snapshot's metadata and its file from the start.
    pub(crate) fn current(&self) -> io::Result<Option<(Meta, File)>> {
        let mut file = match File::open(&self.current) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let meta = read_meta(&mut file)?;
        file.seek(SeekFrom::Start(0))?;
        Ok(Some((meta, file)))
    }
}

fn write_meta(file: &mut File, meta: &Meta) -> io::Result<()> {
    let meta = serde_json::to_vec(meta).map_err(io::Error::other)?;
    let length = u32::try_from(meta.len())
        .ok()
        .filter(|length| *length <= META_LIMIT)
        .ok_or_else(|| io::Error::other("snapshot metadata is too large"))?;
    file.write_all(&length.to_be_bytes())?;
    file.write_all(&meta)
}

/// Read the metadata header, leaving `file` at the payload.
pub(crate) fn read_meta(file: &mut impl Read) -> io::Result<Meta> {
    let mut length = [0; 4];
    file.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length);
    if length > META_LIMIT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid snapshot metadata",
        ));
    }
    let mut meta = vec![0; length as usize];
    file.read_exact(&mut meta)?;
    serde_json::from_slice(&meta)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid snapshot metadata"))
}

/// A unique suffix without a random number dependency.
pub(crate) fn unique() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos())
}
