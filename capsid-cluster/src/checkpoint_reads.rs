use std::{collections::BTreeMap, fs::File, time::Duration};

use capsid_client::Stream;
use capsid_cluster_protocol::CHECKPOINT_ALPN;
use capsid_core::{ErrorReport as _, len_u64};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::load_membership;
use capsid_model::{CheckpointId, NodeId, cluster::Role};
use capsid_protocol::forwarding;
use capsid_runtime::firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY};
use capsid_transfer::{EXTENT_BYTES, Part, read_extent_from};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
    task, time,
};
use tokio_rustls::server;

use crate::private_services::{self, RouteTable};

// How long a reader's connection may wait between requests.
const IDLE_TIMEOUT: Duration = Duration::from_mins(1);

// How many times a reader connects again for one request.
const ATTEMPTS: usize = 3;

const MAX_REQUEST_BYTES: u64 = 4096;

// A manifest of at most 1 MiB, or an extent and its marker, and the reply's
// own marker.
const MAX_REPLY_BYTES: u64 = 2 * (EXTENT_BYTES as u64 + 1);

const READ: u8 = 0;

const REFUSED: u8 = 1;

const FILES: [&str; 3] = [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK];

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadRequest {
    checkpoint: CheckpointId,
    part: Part,
    offset: u64,
}

// A checkpoint's files as a reader's connection holds them open, so a copy
// under way outlives the checkpoint's removal, as when a move removes its
// checkpoint once the replacement runs.
struct Held {
    checkpoint: CheckpointId,
    manifest: Vec<u8>,
    files: BTreeMap<&'static str, File>,
}

impl Held {
    // Opens the files of `checkpoint` for `reader`, if this worker's routes
    // name it as a reader of a checkpoint held here.
    fn open(root: &StateRoot, checkpoint: CheckpointId, reader: NodeId) -> Result<Self> {
        let here = load_membership(root, Role::Worker)?.certificate.member.node;
        let routed = RouteTable::load(root)?.is_some_and(|table| {
            table.checkpoints.iter().any(|route| {
                route.checkpoint == checkpoint
                    && route.holder == here
                    && route.readers.contains(&reader)
            })
        });
        if !routed {
            return Err(Error::denied(format!(
                "worker {reader} restores no checkpoint {checkpoint} held here"
            )));
        }

        let directory = root.checkpoint(checkpoint);
        let manifest = capsid_transfer::read_manifest(&directory, MAX_REPLY_BYTES)?;
        let mut files = BTreeMap::new();
        for name in FILES {
            files.insert(name, capsid_transfer::open_file(&directory.join(name))?);
        }
        Ok(Self {
            checkpoint,
            manifest,
            files,
        })
    }

    fn read(&self, part: &Part, offset: u64) -> Result<Vec<u8>> {
        match part {
            Part::Manifest => Ok(self.manifest.clone()),
            Part::File { name } => {
                let file = self
                    .files
                    .get(name.as_str())
                    .ok_or_else(|| Error::invalid("a checkpoint has no such file"))?;
                read_extent_from(file, offset)
            }
        }
    }
}

// Serves the reads of one worker that restores checkpoints held here, until
// it closes the connection or stays idle.
pub(crate) async fn incoming<T>(root: StateRoot, mut stream: server::TlsStream<T>) -> Result<()>
where
    T: Stream + 'static,
{
    let reader = private_services::peer_worker(&root, &stream, "a checkpoint read")?;
    let mut held: Option<Held> = None;
    loop {
        let Ok(message) =
            time::timeout(IDLE_TIMEOUT, read_message(&mut stream, MAX_REQUEST_BYTES)).await
        else {
            return Ok(());
        };
        let Ok(message) = message else {
            return Ok(());
        };
        let request: ReadRequest = serde_json::from_slice(&message)?;
        let answer = task::block_in_place(|| {
            if held
                .as_ref()
                .is_none_or(|held| held.checkpoint != request.checkpoint)
            {
                held = Some(Held::open(&root, request.checkpoint, reader)?);
            }
            held.as_ref()
                .ok_or_else(|| Error::internal("no checkpoint is open"))?
                .read(&request.part, request.offset)
        });
        let mut reply = Vec::new();
        match answer {
            Ok(bytes) => {
                reply.push(READ);
                reply.extend_from_slice(&bytes);
            }
            Err(error) => {
                reply.push(REFUSED);
                reply.extend_from_slice(error.report().to_string().as_bytes());
            }
        }

        write_message(&mut stream, &reply).await?;
    }
}

// Reads one checkpoint from the worker that holds it, over one connection
// that it opens again when it breaks.
pub(crate) struct HolderReads {
    root: StateRoot,
    holder: NodeId,
    checkpoint: CheckpointId,
    stream: Option<Box<dyn Stream>>,
}

impl HolderReads {
    pub(crate) fn new(root: StateRoot, holder: NodeId, checkpoint: CheckpointId) -> Self {
        Self {
            root,
            holder,
            checkpoint,
            stream: None,
        }
    }

    pub(crate) async fn read(&mut self, part: Part, offset: u64) -> Result<Vec<u8>> {
        let request = serde_json::to_vec(&ReadRequest {
            checkpoint: self.checkpoint,
            part,
            offset,
        })?;
        let mut failure = None;
        for _ in 0..ATTEMPTS {
            match self.exchange(&request).await {
                Ok(reply) => return answer(&reply),
                Err(error) => {
                    self.stream = None;
                    failure = Some(error);
                }
            }
        }
        Err(failure.unwrap_or_else(|| Error::internal("no attempt to read the checkpoint")))
    }

    async fn exchange(&mut self, request: &[u8]) -> Result<Vec<u8>> {
        if self.stream.is_none() {
            let stream =
                private_services::connect_peer(&self.root, self.holder, CHECKPOINT_ALPN).await?;
            self.stream = Some(Box::new(stream));
        }

        let stream = self
            .stream
            .as_mut()
            .ok_or_else(|| Error::internal("no connection to the checkpoint's holder"))?;
        capsid_host::with_deadline(forwarding::CONNECT_TIMEOUT, "checkpoint read", async {
            write_message(stream, request).await?;
            read_message(stream, MAX_REPLY_BYTES).await
        })
        .await?
    }
}

fn answer(reply: &[u8]) -> Result<Vec<u8>> {
    match reply.split_first() {
        Some((&READ, bytes)) => Ok(bytes.to_vec()),
        Some((&REFUSED, reason)) => Err(Error::conflict(format!(
            "the checkpoint's holder refused the read: {}",
            String::from_utf8_lossy(reason)
        ))),
        _ => Err(Error::invalid("invalid reply from the checkpoint's holder")),
    }
}

async fn write_message(stream: &mut (impl AsyncWrite + Unpin), message: &[u8]) -> Result<()> {
    stream.write_u64(len_u64(message.len())).await?;
    stream.write_all(message).await?;
    stream.flush().await?;
    Ok(())
}

async fn read_message(stream: &mut (impl AsyncRead + Unpin), most: u64) -> Result<Vec<u8>> {
    let length = stream.read_u64().await?;
    if length > most {
        return Err(Error::invalid(format!(
            "a checkpoint read holds at most {most} bytes, not {length}"
        )));
    }

    let mut message = vec![0; usize::try_from(length)?];
    stream.read_exact(&mut message).await?;
    Ok(message)
}
