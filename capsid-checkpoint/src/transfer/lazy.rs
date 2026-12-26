use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File, Permissions},
    future::Future,
    io::Write as _,
    os::unix::fs::{FileExt, PermissionsExt},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

use capsid_core::{Scratch, files, len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_host::{
    FETCHED, MANIFEST, StateRoot,
    net::Acceptor,
    secret::{PREFIX_LEN, header_bytes},
};
use capsid_model::CheckpointId;
use capsid_runtime::firecracker::SNAPSHOT_MEMORY;
use capsid_transfer::{Contents, Part, Staging, StagingPurpose, staging_path};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{UnixListener, UnixStream},
    sync::watch,
    task,
};

use super::{accept, reserve};

// How often a lazy copy marks its staging as in use. The sweep removes
// staging that hasn't changed for `STAGING_GRACE`, and a restore runs from
// this one until the copy is whole.
const TOUCH_INTERVAL: Duration = Duration::from_mins(1);

// The socket in a lazy copy's staging on which its restore's page server
// asks for the pieces the guest touches.
pub(crate) const PIECES_SOCKET: &str = "pieces.sock";

// Where a checkpoint is copied to this worker; while the copy is lazy, its
// restore runs from here.
pub fn directory(root: &StateRoot, id: CheckpointId) -> PathBuf {
    staging_path(&root.checkpoint(id), StagingPurpose::Fetch)
}

// Whether a lazy copy has what a restore needs before its memory: the
// manifest, the machine state, the disk, and the memory's header.
pub fn ready(root: &StateRoot, id: CheckpointId) -> Result<bool> {
    let directory = directory(root, id);
    Ok(directory.join(MANIFEST).try_exists()? && directory.join(PIECES_SOCKET).try_exists()?)
}

// The byte ranges of the memory file that have arrived, as disjoint ranges
// by their start.
#[derive(Debug, Default)]
pub(crate) struct Coverage {
    ranges: BTreeMap<u64, u64>,
}

impl Coverage {
    pub(crate) fn add(&mut self, mut start: u64, mut end: u64) {
        let touching: Vec<(u64, u64)> = self
            .ranges
            .range(..=end)
            .filter(|(_, last)| **last >= start)
            .map(|(first, last)| (*first, *last))
            .collect();
        for (first, last) in touching {
            self.ranges.remove(&first);
            start = start.min(first);
            end = end.max(last);
        }

        self.ranges.insert(start, end);
    }

    // The first offset in `start..end` that has not arrived.
    pub(crate) fn gap(&self, start: u64, end: u64) -> Option<u64> {
        let at = match self.ranges.range(..=start).next_back() {
            Some((_, last)) if *last > start => *last,
            _ => start,
        };
        (at < end).then_some(at)
    }
}

// What the fetch and the page server's requests share: what has arrived,
// and the ranges asked for that come before the rest.
#[derive(Default)]
struct Arrivals {
    coverage: Coverage,

    asked: VecDeque<(u64, u64)>,
}

impl Arrivals {
    // The next offset to fetch: the first gap of the oldest range still
    // asked for, else the first gap in the file.
    fn next(&mut self, size: u64) -> Option<u64> {
        while let Some(&(start, end)) = self.asked.front() {
            if let Some(at) = self.coverage.gap(start, end) {
                return Some(at);
            }

            self.asked.pop_front();
        }
        self.coverage.gap(0, size)
    }
}

// Copies a checkpoint from its holder so that a restore can start before the
// memory has arrived: once the machine state, the disk, and the memory's
// header are here, it opens `PIECES_SOCKET` and fetches the pieces the page
// server asks for first and the rest in order, then publishes the copy as
// `fetch` does.
pub async fn fetch<F, Fut>(root: &StateRoot, id: CheckpointId, mut request: F) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let bytes = request(Part::Manifest, 0).await?;
    let manifest = accept(id, &bytes, None)?;
    let scratch = Scratch::new(directory(root, id));
    let reserved = reserve(root, &manifest, scratch.path())?;
    let staging = task::block_in_place(|| {
        Staging::create(
            scratch.path().to_owned(),
            capsid_transfer::Manifest::files(&manifest),
            Contents::Sealed,
        )
    })?;
    // Everything but the memory arrives whole before the restore starts.
    let whole = capsid_transfer::Manifest::files(&manifest)
        .into_iter()
        .map(|(name, _)| name)
        .filter(|name| name != SNAPSHOT_MEMORY);
    for name in whole {
        let size = size_of(&staging, &name)?;
        let mut offset = 0;
        while offset < size {
            let reply = request(file(&name), offset).await?;
            offset = task::block_in_place(|| staging.write(&name, offset, &reply))?;
        }
    }

    let size = size_of(&staging, SNAPSHOT_MEMORY)?;
    let shared = Arc::new(Mutex::new(Arrivals::default()));
    let (arrived, _) = watch::channel(());
    // The memory's header comes first, since a restore opens it before any
    // piece; its prefix says how long it is.
    fetch_front(
        &staging,
        &shared,
        &arrived,
        &mut request,
        len_u64(PREFIX_LEN).min(size),
    )
    .await?;
    let mut prefix = [0; PREFIX_LEN];
    task::block_in_place(|| {
        File::open(staging.directory().join(SNAPSHOT_MEMORY))?.read_exact_at(&mut prefix, 0)
    })?;
    let header = header_bytes(&prefix)?.min(size);
    fetch_front(&staging, &shared, &arrived, &mut request, header).await?;

    files::atomic_write(&staging.directory().join(MANIFEST), |file| {
        file.write_all(&bytes)
    })?;
    let socket = staging.directory().join(PIECES_SOCKET);
    let mut listener = Acceptor::new(UnixListener::bind(&socket)?, "checkpoint pieces");
    fs::set_permissions(&socket, Permissions::from_mode(0o600))?;
    let serving = {
        let (shared, arrived) = (Arc::clone(&shared), arrived.clone());
        tokio::spawn(async move {
            loop {
                let stream = listener.next().await;
                let (shared, changes) = (Arc::clone(&shared), arrived.subscribe());
                tokio::spawn(answer(shared, changes, stream));
            }
        })
    };

    let result = async {
        let mut touched = Instant::now();
        loop {
            let next = lock(&shared).next(size);
            let Some(at) = next else {
                return Ok::<_, Error>(());
            };
            fetch_memory(&staging, &shared, &arrived, &mut request, at).await?;
            if touched.elapsed() >= TOUCH_INTERVAL {
                File::open(staging.directory())?.set_modified(SystemTime::now())?;
                touched = Instant::now();
            }
        }
    }
    .await;
    serving.abort();
    result?;

    fs::remove_file(&socket)?;
    let extras = [(MANIFEST, bytes.as_slice()), (FETCHED, b"".as_slice())];
    task::block_in_place(|| staging.publish(&root.checkpoint(id), &extras))?;
    drop(scratch);
    drop(reserved);
    Ok(())
}

fn file(name: &str) -> Part {
    Part::File {
        name: name.to_owned(),
    }
}

fn size_of(staging: &Staging, name: &str) -> Result<u64> {
    staging
        .files()
        .iter()
        .find(|(file, _)| file == name)
        .map(|(_, artifact)| artifact.size_bytes)
        .ok_or_else(|| Error::internal("a checkpoint manifest lacks one of its files"))
}

// Fetches the memory up to `end`.
async fn fetch_front<F, Fut>(
    staging: &Staging,
    shared: &Mutex<Arrivals>,
    arrived: &watch::Sender<()>,
    request: &mut F,
    end: u64,
) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    loop {
        let next = lock(shared).coverage.gap(0, end);
        let Some(at) = next else {
            return Ok(());
        };
        fetch_memory(staging, shared, arrived, request, at).await?;
    }
}

// Fetches the memory's extent at `at` and records it.
async fn fetch_memory<F, Fut>(
    staging: &Staging,
    shared: &Mutex<Arrivals>,
    arrived: &watch::Sender<()>,
    request: &mut F,
    at: u64,
) -> Result<()>
where
    F: FnMut(Part, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>>>,
{
    let reply = request(file(SNAPSHOT_MEMORY), at).await?;
    let end = task::block_in_place(|| staging.write(SNAPSHOT_MEMORY, at, &reply))?;
    lock(shared).coverage.add(at, end);
    arrived.send_replace(());
    Ok(())
}

// Answers the page server's requests on one connection: each is a range of
// the memory file as two big-endian numbers, an offset and a length, and the
// answer is a zero byte once all of it has arrived. A fetch that fails
// drops the connection.
async fn answer(
    shared: Arc<Mutex<Arrivals>>,
    mut changes: watch::Receiver<()>,
    mut stream: UnixStream,
) -> Result<()> {
    loop {
        let Ok(start) = stream.read_u64().await else {
            return Ok(());
        };
        let end = start.saturating_add(stream.read_u64().await?);
        {
            let mut arrivals = lock(&shared);
            if arrivals.coverage.gap(start, end).is_some() {
                arrivals.asked.push_back((start, end));
            }
        }

        loop {
            let missing = lock(&shared).coverage.gap(start, end).is_some();
            if !missing {
                break;
            }

            // no-slop-allow: no-discarded-error -- the receive error says only that the fetch dropped its sender, which the message states
            changes
                .changed()
                .await
                .map_err(|_| Error::busy("the copy of the checkpoint stopped"))?;
        }

        stream.write_all(&[0]).await?;
    }
}
