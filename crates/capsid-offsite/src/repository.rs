use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io, mem,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use capsid_core::{
    IgnoreNotFound as _, diagnostic, len_u64,
    sync::lock,
    units::{MIB, bytes_usize},
};
use capsid_host::secret::SealingKey;
use capsid_model::{
    ClusterId,
    offsite::{Backup, BackupName},
    time::UnixMillis,
    versions,
};
use capsid_protocol::{ContentDigest, Hasher};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    fs::File as DiskFile,
    io::{AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
};
use uuid::Uuid;

use crate::{
    bucket::Bucket,
    courier::Pass,
    error::{Error, Result},
    index::{File, Files, Index, Space, check_format},
    key::{Key, PieceName},
};

pub const PIECE_BYTES: u64 = 4 * MIB;

pub(crate) const PIECE_LIMIT: usize = bytes_usize(PIECE_BYTES) + 64;

const MARKER: &str = "capsid.json";

const MAX_MARKER_BYTES: usize = 4096;

const BACKUPS: &str = "backups/";

const PIECES: &str = "pieces/";

const SNAPSHOT: &str = "snapshot";

const INDEX: &str = "index";

const MAX_INDEX_BYTES: usize = bytes_usize(64 * MIB);

const PROBE: &str = "probe";

const PROBE_CONTENT: &[u8] = b"capsid";

// Requests for small objects at once.
const CONCURRENT: usize = 8;

// What nobody names is left for this long, for a backup that is being made.
const UNUSED_GRACE: Duration = Duration::from_hours(24);

// What the prefix belongs to, which anybody who can read the bucket sees.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    format: u32,

    cluster: ClusterId,
}

// The backups of one cluster in its bucket.
#[derive(Clone)]
pub struct Repository {
    bucket: Bucket,

    key: SealingKey,
}

// What its maker says about a new backup.
pub struct Draft {
    pub cluster: ClusterId,

    pub backup: Backup,

    pub catalog: ContentDigest,

    pub host: Option<Value>,
}

// What a pruning removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pruned {
    pub backups: u64,

    pub pieces: u64,

    // The credentials may not delete, which can be on purpose.
    pub refused: bool,
}

impl Repository {
    pub fn new(bucket: Bucket, key: SealingKey) -> Self {
        Self { bucket, key }
    }

    pub fn bucket(&self) -> &Bucket {
        &self.bucket
    }

    // Takes an empty prefix for `cluster`, and refuses one of another cluster or
    // of controllers that were restored after `era`.
    pub async fn claim(&self, cluster: ClusterId, era: u64) -> Result<()> {
        match marker(&self.bucket).await? {
            None => {
                let marker = Marker {
                    format: versions::OFFSITE,
                    cluster,
                };
                self.bucket
                    .put(MARKER, serde_json::to_vec(&marker)?.into())
                    .await?;
            }
            Some(marker) if marker.cluster != cluster => {
                return Err(Error::conflict(format!(
                    "the bucket has the backups of cluster {}; choose another prefix",
                    marker.cluster
                )));
            }
            Some(_) => {}
        }

        let newest = backups(&self.bucket).await?.pop();
        if let Some(newest) = newest.filter(|newest| newest.era > era) {
            return Err(Error::precondition_failed(format!(
                "the bucket has backup {newest} of controllers that were restored later than these"
            )));
        }
        Ok(())
    }

    pub async fn index(&self, name: BackupName) -> Result<Index> {
        let sealed = self
            .bucket
            .get(&object(name, INDEX), MAX_INDEX_BYTES)
            .await?
            .ok_or_else(|| Error::not_found(format!("the bucket has no backup {name}")))?;
        Index::open(&self.key, name, &sealed)
    }

    // What each complete backup has, the oldest first.
    pub async fn list(&self) -> Result<Vec<Backup>> {
        let names = backups(&self.bucket).await?;
        let indexes = names.into_iter().map(|name| self.index(name));
        let indexes: Vec<Index> = stream::iter(indexes)
            .buffered(CONCURRENT)
            .try_collect()
            .await?;
        Ok(indexes.into_iter().map(|index| index.backup).collect())
    }

    pub async fn files(&self, index: &Index) -> Result<Files> {
        let mut reads = Vec::new();
        for shard in &index.shards {
            reads.push(self.shard(shard));
        }

        let shards: Vec<Vec<File>> = stream::iter(reads)
            .buffer_unordered(CONCURRENT)
            .try_collect()
            .await?;
        let mut files = Files::default();
        for file in shards.into_iter().flatten() {
            files.insert(file);
        }
        Ok(files)
    }

    async fn shard(&self, shard: &File) -> Result<Vec<File>> {
        Ok(serde_json::from_slice(&self.read(shard).await?)?)
    }

    // The whole content of a small file.
    pub async fn read(&self, file: &File) -> Result<Vec<u8>> {
        let mut content = Vec::new();
        self.fetch(file, &mut content).await?;
        Ok(content)
    }

    // Writes a file of a backup to `out`, and fails if it isn't the one that its
    // digest names.
    pub async fn fetch(&self, file: &File, out: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        let mut hasher = Hasher::default();
        for digest in file.pieces() {
            let content = self.piece(file.space, digest).await?;
            hasher.update(&content);
            out.write_all(&content).await?;
        }

        out.flush().await?;
        if hasher.digest() != file.digest {
            return Err(Error::corrupt(format!(
                "the bucket has another file than {}",
                file.digest
            )));
        }
        Ok(())
    }

    // Reads one piece of a file back, whichever it is.
    pub async fn sample(&self, file: &File) -> Result<()> {
        let pieces = file.pieces();
        let Some(which) = Uuid::new_v4()
            .as_u128()
            .checked_rem(u128::from(len_u64(pieces.len())))
        else {
            return Ok(());
        };
        let digest = usize::try_from(which)
            .ok()
            .and_then(|which| pieces.get(which));
        if let Some(digest) = digest {
            self.piece(file.space, digest).await?;
        }
        Ok(())
    }

    pub(crate) async fn piece(&self, space: Space, digest: &ContentDigest) -> Result<Vec<u8>> {
        let piece = Key::new(&self.key, space).piece(digest);
        let sealed = self
            .bucket
            .get(&piece_object(piece.name), PIECE_LIMIT)
            .await?
            .ok_or_else(|| Error::not_found(format!("the bucket has no piece {}", piece.name)))?;
        piece.open(sealed.into(), digest)
    }

    // The names of all pieces, with when each was written.
    pub async fn pieces(&self) -> Result<HashMap<PieceName, Option<UnixMillis>>> {
        let listed = self.bucket.list(PIECES).await?;
        Ok(listed
            .into_iter()
            .filter_map(|object| {
                let name = object.name.strip_prefix(PIECES)?.parse().ok()?;
                Some((name, object.modified))
            })
            .collect())
    }

    // Stores the list of files, then the snapshot, then the index, which makes
    // it a backup.
    pub async fn publish(
        &self,
        uploads: &Uploads,
        draft: Draft,
        snapshot: &Path,
        files: &Files,
    ) -> Result<Backup> {
        let mut backup = draft.backup;
        let mut shards = Vec::new();
        for shard in sharded(files) {
            shards.push(
                self.send_bytes(uploads, Space::Cluster, &serde_json::to_vec(&shard)?)
                    .await?,
            );
        }

        let mut reader = DiskFile::open(snapshot).await?;
        let mut hasher = Hasher::default();
        while let Some(chunk) = read_piece(&mut reader).await? {
            hasher.update(&chunk);
        }

        self.bucket
            .put_file(&object(backup.name, SNAPSHOT), snapshot)
            .await?;
        backup.sent_bytes = uploads.sent_bytes() + hasher.length();
        let index = Index {
            format: versions::OFFSITE,
            cluster: draft.cluster,
            backup: backup.clone(),
            snapshot: hasher.digest(),
            shards,
            catalog: draft.catalog,
            host: draft.host,
        };
        self.bucket
            .put(&object(backup.name, INDEX), index.seal(&self.key)?.into())
            .await?;
        Ok(backup)
    }

    // Whether the bucket has all of `file`.
    pub fn has(&self, uploads: &Uploads, file: &File) -> bool {
        let key = Key::new(&self.key, file.space);
        let names = lock(&uploads.names);
        file.pieces()
            .iter()
            .all(|piece| names.contains(&key.name(piece)))
    }

    // Has the pieces of `file` sent again, since the bucket has another content.
    pub fn forget(&self, uploads: &Uploads, file: &File) {
        let key = Key::new(&self.key, file.space);
        let mut names = lock(&uploads.names);
        for piece in file.pieces() {
            names.remove(&key.name(piece));
        }
    }

    // Sends what the bucket lacks of the file at `path`; nothing if there is none, or
    // if it is damaged.
    pub async fn send_file(
        &self,
        uploads: &Uploads,
        space: Space,
        digest: &ContentDigest,
        path: &Path,
    ) -> Result<Option<File>> {
        let Some(mut reader) = DiskFile::open(path).await.ignore_not_found()? else {
            return Ok(None);
        };
        let mut outgoing = self.outgoing(uploads, space);
        while let Some(content) = read_piece(&mut reader).await? {
            outgoing.write(&content).await?;
        }

        let file = outgoing.finish().await?;
        if file.digest != *digest {
            diagnostic::error!("the file of {digest} on this host is damaged");
            return Ok(None);
        }
        Ok(Some(file))
    }

    pub async fn send_bytes(
        &self,
        uploads: &Uploads,
        space: Space,
        content: &[u8],
    ) -> Result<File> {
        let mut outgoing = self.outgoing(uploads, space);
        outgoing.write(content).await?;
        outgoing.finish().await
    }

    // Starts a file whose content comes in parts.
    pub fn outgoing<'a>(&'a self, uploads: &'a Uploads, space: Space) -> Outgoing<'a> {
        Outgoing {
            repository: self,
            uploads,
            space,
            key: Key::new(&self.key, space),
            hasher: Hasher::default(),
            held: Vec::new(),
            pieces: Vec::new(),
        }
    }

    async fn send_piece(
        &self,
        uploads: &Uploads,
        key: &Key,
        content: Vec<u8>,
    ) -> Result<ContentDigest> {
        let digest = ContentDigest::of(&content);
        let piece = key.piece(&digest);
        if lock(&uploads.names).contains(&piece.name) {
            return Ok(digest);
        }

        let sealed = piece.seal(content)?;
        let bytes = len_u64(sealed.len());
        self.bucket
            .put(&piece_object(piece.name), sealed.into())
            .await?;
        uploads.add(piece.name, bytes);
        Ok(digest)
    }

    // Lets another host send a piece; nothing if the bucket has it.
    pub fn pass_to_put(
        &self,
        uploads: &Uploads,
        space: Space,
        digest: &ContentDigest,
    ) -> Option<Pass> {
        let piece = Key::new(&self.key, space).piece(digest);
        let there = lock(&uploads.names).contains(&piece.name);
        (!there).then(|| Pass {
            url: self
                .bucket
                .signed_put(&piece_object(piece.name))
                .to_string(),
            piece,
        })
    }

    pub fn pass_to_get(&self, space: Space, digest: &ContentDigest) -> Pass {
        let piece = Key::new(&self.key, space).piece(digest);
        Pass {
            url: self
                .bucket
                .signed_get(&piece_object(piece.name))
                .to_string(),
            piece,
        }
    }

    // Deletes the backups that `keep` and `keep_days` leave out, then the pieces
    // that no other backup names.
    pub async fn prune(
        &self,
        uploads: &Uploads,
        keep: u16,
        keep_days: u16,
        now: UnixMillis,
    ) -> Result<Pruned> {
        let mut pruned = Pruned::default();
        let mut names = backups(&self.bucket).await?;
        let kept = kept(&names, keep, keep_days);
        names.retain(|name| !kept.contains(name));
        for name in names {
            // Without its index it isn't a backup, so that goes first.
            for part in [INDEX, SNAPSHOT] {
                if !self.delete(&object(name, part)).await? {
                    pruned.refused = true;
                    return Ok(pruned);
                }
            }

            pruned.backups += 1;
        }

        let used = self.used(&kept).await?;
        let unused = |modified: Option<UnixMillis>| {
            modified.is_some_and(|modified| now.duration_since(modified) > UNUSED_GRACE)
        };
        for (name, modified) in self.pieces().await? {
            if used.contains(&name) || !unused(modified) {
                continue;
            }

            if !self.delete(&piece_object(name)).await? {
                pruned.refused = true;
                return Ok(pruned);
            }

            lock(&uploads.names).remove(&name);
            pruned.pieces += 1;
        }

        for listed in self.bucket.list(BACKUPS).await? {
            let whole = backup_part(&listed.name).is_some_and(|(name, _)| kept.contains(&name));
            if !whole && unused(listed.modified) && !self.delete(&listed.name).await? {
                pruned.refused = true;
                break;
            }
        }
        Ok(pruned)
    }

    // Whether it's gone; not if the credentials may not delete.
    async fn delete(&self, name: &str) -> Result<bool> {
        match self.bucket.delete(name).await {
            Ok(()) => Ok(true),
            Err(Error::Refused { status: 403, .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    // The pieces that the files of these backups have. Most backups share most of
    // their shards, so each is read once.
    async fn used(&self, backups: &HashSet<BackupName>) -> Result<HashSet<PieceName>> {
        let cluster = Key::new(&self.key, Space::Cluster);
        let mut used = HashSet::new();
        let mut read = HashSet::new();
        for name in backups {
            let index = self.index(*name).await?;
            for shard in &index.shards {
                if !read.insert(shard.digest.clone()) {
                    continue;
                }

                used.extend(shard.pieces().iter().map(|piece| cluster.name(piece)));
                for file in self.shard(shard).await? {
                    let key = Key::new(&self.key, file.space);
                    used.extend(file.pieces().iter().map(|piece| key.name(piece)));
                }
            }
        }
        Ok(used)
    }
}

// A file on its way to the bucket, which is sent piece by piece as it comes.
pub struct Outgoing<'a> {
    repository: &'a Repository,

    uploads: &'a Uploads,

    space: Space,

    key: Key,

    hasher: Hasher,

    // What came since the last whole piece.
    held: Vec<u8>,

    pieces: Vec<ContentDigest>,
}

impl Outgoing<'_> {
    pub async fn write(&mut self, mut content: &[u8]) -> Result<()> {
        self.hasher.update(content);
        while !content.is_empty() {
            let room = bytes_usize(PIECE_BYTES) - self.held.len();
            let (now, later) = content.split_at(room.min(content.len()));
            self.held.extend_from_slice(now);
            content = later;
            if now.len() == room {
                self.send().await?;
            }
        }
        Ok(())
    }

    async fn send(&mut self) -> Result<()> {
        let piece = mem::take(&mut self.held);
        let sent = self.repository.send_piece(self.uploads, &self.key, piece);
        self.pieces.push(sent.await?);
        Ok(())
    }

    pub async fn finish(mut self) -> Result<File> {
        if !self.held.is_empty() {
            self.send().await?;
        }
        Ok(File::new(
            self.space,
            self.hasher.digest(),
            self.hasher.length(),
            self.pieces,
        ))
    }
}

// What one leader knows of the pieces in the bucket.
#[derive(Debug, Default)]
pub struct Uploads {
    names: Mutex<HashSet<PieceName>>,

    sent: AtomicU64,
}

impl Uploads {
    pub fn new(names: impl IntoIterator<Item = PieceName>) -> Self {
        Self {
            names: Mutex::new(names.into_iter().collect()),
            sent: AtomicU64::new(0),
        }
    }

    // Starts counting what the next backup sends.
    pub fn reset(&self) {
        self.sent.store(0, Ordering::Relaxed);
    }

    // Takes note of a piece of `bytes` that was sent.
    pub fn add(&self, name: PieceName, bytes: u64) {
        lock(&self.names).insert(name);
        self.sent.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn sent_bytes(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }
}

// Writes, reads, and deletes an object, to tell whether the credentials are any
// good. `write` is off for a cluster that may only read yet.
pub async fn check(bucket: &Bucket, write: bool) -> Result<()> {
    if !write {
        marker(bucket).await?;
        return Ok(());
    }

    bucket.put(PROBE, Bytes::from_static(PROBE_CONTENT)).await?;
    let read = bucket.get(PROBE, PROBE_CONTENT.len()).await?;
    if read.as_deref() != Some(PROBE_CONTENT) {
        return Err(Error::invalid(
            "the bucket doesn't give back what was written to it",
        ));
    }

    match bucket.delete(PROBE).await {
        // Credentials that can't delete protect the backups.
        Err(Error::Refused { status: 403, .. }) => Ok(()),
        done => done,
    }
}

// The complete backups, the oldest first. It needs no key.
pub async fn backups(bucket: &Bucket) -> Result<Vec<BackupName>> {
    let mut names: Vec<BackupName> = bucket
        .list(BACKUPS)
        .await?
        .iter()
        .filter_map(|listed| backup_part(&listed.name))
        .filter(|(_, part)| *part == INDEX)
        .map(|(name, _)| name)
        .collect();
    names.sort_unstable();
    Ok(names)
}

// Writes the snapshot of a backup to `out`, which tells whose key opens the rest.
pub async fn fetch_snapshot(
    bucket: &Bucket,
    name: BackupName,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    if bucket.download(&object(name, SNAPSHOT), out).await? {
        Ok(())
    } else {
        Err(Error::not_found(format!("the bucket has no backup {name}")))
    }
}

async fn marker(bucket: &Bucket) -> Result<Option<Marker>> {
    let Some(content) = bucket.get(MARKER, MAX_MARKER_BYTES).await? else {
        return Ok(None);
    };
    let marker: Marker = serde_json::from_slice(&content)?;
    check_format(marker.format)?;
    Ok(Some(marker))
}

fn object(name: BackupName, part: &str) -> String {
    format!("{BACKUPS}{name}/{part}")
}

fn piece_object(name: PieceName) -> String {
    format!("{PIECES}{name}")
}

fn backup_part(object: &str) -> Option<(BackupName, &str)> {
    let (name, part) = object.strip_prefix(BACKUPS)?.split_once('/')?;
    Some((name.parse().ok()?, part))
}

// The files by the first byte of their digests, so that a changed file changes
// one shard.
fn sharded(files: &Files) -> impl Iterator<Item = Vec<&File>> {
    let mut shards: BTreeMap<u8, Vec<&File>> = BTreeMap::new();
    for file in files.iter() {
        let [first, ..] = file.digest.to_bytes();
        shards.entry(first).or_default().push(file);
    }
    shards.into_values().map(|mut shard| {
        shard.sort_unstable();
        shard
    })
}

// The newest `keep`, and the first one of each of the last `keep_days` days.
fn kept(names: &[BackupName], keep: u16, keep_days: u16) -> HashSet<BackupName> {
    const DAY_SECS: u64 = 24 * 60 * 60;

    let mut kept: HashSet<BackupName> = names
        .iter()
        .rev()
        .take(usize::from(keep))
        .copied()
        .collect();
    let day = |name: &BackupName| name.at.as_secs() / DAY_SECS;
    let Some(today) = names.last().map(day) else {
        return kept;
    };
    let mut days = HashSet::new();
    for name in names {
        if day(name) + u64::from(keep_days) > today && days.insert((name.era, day(name))) {
            kept.insert(*name);
        }
    }
    kept
}

// The next piece of a file; nothing at its end.
async fn read_piece(reader: &mut DiskFile) -> io::Result<Option<Vec<u8>>> {
    let mut content = Vec::new();
    reader.take(PIECE_BYTES).read_to_end(&mut content).await?;
    Ok(Some(content).filter(|content| !content.is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_the_newest_backups_stay_and_the_first_of_each_day() {
        const HOUR_SECS: u64 = 60 * 60;

        let name = |hour| BackupName::new(1, UnixMillis::from_secs(hour * HOUR_SECS));
        let names: Vec<BackupName> = (0..240).map(name).collect();
        let kept = kept(&names, 3, 4);
        let expected = [6 * 24, 7 * 24, 8 * 24, 9 * 24, 237, 238, 239].map(name);
        assert_eq!(kept, HashSet::from(expected));
    }
}
