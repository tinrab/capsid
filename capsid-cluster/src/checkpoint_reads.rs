use std::{
    collections::BTreeMap,
    fs::File,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_client::Stream;
use capsid_cluster_protocol::WorkerProtocol;
use capsid_core::{len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, with_deadline};
use capsid_model::{CheckpointId, NodeId, checkpoint::Manifest};
use capsid_transfer::{EXTENT_BYTES, Part, read_extent_from};
use serde::{Deserialize, Serialize};
use tokio::task;
use tokio_rustls::server::TlsStream;

use crate::{
    ingress_server::Ends,
    peer_connections::{self, Connection},
    private_services::RouteTable,
};

const READ_TIMEOUT: Duration = Duration::from_secs(10);

// How many times a reader asks for one part. A sandbox may already run from a
// copy that still arrives, so one lost connection must not end the copy.
const ATTEMPTS: usize = 3;

// A manifest of at most 1 MiB, or an extent and its marker.
const MAX_MESSAGE_BYTES: u64 = 2 * (EXTENT_BYTES as u64 + 1);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadRequest {
    checkpoint: CheckpointId,

    part: Part,

    offset: u64,
}

// A checkpoint's files as a reader's connection holds them open, so a copy
// under way outlives the checkpoint's removal.
struct Held {
    checkpoint: CheckpointId,

    manifest: Vec<u8>,

    files: BTreeMap<String, File>,
}

impl Held {
    // Opens the files of `checkpoint` for `reader`, if this worker's routes
    // name it as a reader of a checkpoint held here.
    fn open(root: &StateRoot, checkpoint: CheckpointId, ends: Ends) -> Result<Self> {
        let Ends {
            here, from: reader, ..
        } = ends;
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
        let manifest = capsid_transfer::read_manifest(&directory, MAX_MESSAGE_BYTES)?;
        let parsed: Manifest = serde_json::from_slice(&manifest)?;
        let mut files = BTreeMap::new();
        for (name, _) in capsid_checkpoint::files(&parsed) {
            let file = capsid_transfer::open_file(&directory.join(&name))?;
            files.insert(name, file);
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

// Serves the reads of one worker that restores checkpoints held here.
pub(crate) async fn incoming<T>(root: StateRoot, ends: Ends, stream: TlsStream<T>) -> Result<()>
where
    T: Stream + 'static,
{
    let held: Arc<Mutex<Option<Arc<Held>>>> = Arc::default();
    peer_connections::serve(stream, MAX_MESSAGE_BYTES, move |message| {
        let (root, held) = (root.clone(), Arc::clone(&held));
        async move {
            let request: ReadRequest = serde_json::from_slice(&message)?;
            task::spawn_blocking(move || {
                let open = {
                    let mut held = lock(&held);
                    match &*held {
                        Some(open) if open.checkpoint == request.checkpoint => Arc::clone(open),
                        _ => {
                            let open = Arc::new(Held::open(&root, request.checkpoint, ends)?);
                            *held = Some(Arc::clone(&open));
                            open
                        }
                    }
                };
                open.read(&request.part, request.offset)
            })
            .await?
        }
    })
    .await
}

// Reads one checkpoint from the worker that holds it, over one connection at a
// time, on which the holder keeps the files open.
pub(crate) struct HolderReads {
    root: StateRoot,

    holder: NodeId,

    checkpoint: CheckpointId,

    connection: Option<Connection>,
}

impl HolderReads {
    pub(crate) fn new(root: StateRoot, holder: NodeId, checkpoint: CheckpointId) -> Self {
        Self {
            root,
            holder,
            checkpoint,
            connection: None,
        }
    }

    pub(crate) async fn read(&mut self, part: Part, offset: u64) -> Result<Vec<u8>> {
        let request = serde_json::to_vec(&ReadRequest {
            checkpoint: self.checkpoint,
            part,
            offset,
        })?;
        let mut attempt = 1;
        loop {
            let read = with_deadline(READ_TIMEOUT, "checkpoint read", self.exchange(&request))
                .await
                .map_err(Error::from)
                .flatten();
            // A holder that answered would answer the same again.
            if read.is_ok() || self.connection.is_some() || attempt == ATTEMPTS {
                return read;
            }

            attempt += 1;
        }
    }

    // Keeps the connection only if the holder answered on it.
    async fn exchange(&mut self, request: &[u8]) -> Result<Vec<u8>> {
        let bytes = len_u64(request.len()) + MAX_MESSAGE_BYTES;
        let connection = match self.connection.take() {
            Some(connection) if connection.reserve(bytes) => connection,
            _ => {
                let connection = Connection::connect(
                    &self.root,
                    self.holder,
                    WorkerProtocol::Checkpoint,
                    MAX_MESSAGE_BYTES,
                )
                .await?;
                connection.reserve(bytes);
                connection
            }
        };
        let read = connection.call(request.to_vec(), MAX_MESSAGE_BYTES).await;
        if !connection.closed() {
            self.connection = Some(connection);
        }
        read
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::{Category, testing::Result as TestResult};
    use capsid_model::{checkpoint::CheckpointRoute, cluster::Role};

    use super::*;

    #[test]
    fn test_only_the_readers_of_a_checkpoint_open_its_files() -> TestResult {
        let directory = tempfile::tempdir()?;
        let root = StateRoot::new(directory.path());
        let (here, reader, checkpoint) = (NodeId::new(), NodeId::new(), CheckpointId::new());
        let open = |from| {
            let ends = Ends {
                here,
                from,
                role: Role::Worker,
            };
            Held::open(&root, checkpoint, ends)
                .err()
                .map(|error| error.category())
        };
        assert_eq!(open(reader), Some(Category::PermissionDenied));
        RouteTable {
            checkpoints: vec![CheckpointRoute {
                checkpoint,
                holder: here,
                readers: vec![reader],
                copy: None,
            }],
            ..RouteTable::default()
        }
        .store(&root)?;
        // The files themselves are missing, so a reader gets past the refusal.
        assert_ne!(open(reader), Some(Category::PermissionDenied));
        assert_eq!(open(NodeId::new()), Some(Category::PermissionDenied));
        Ok(())
    }
}
