use std::str;

use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

named_enum! {
    // What a worker serves to other nodes, by the ALPN name that a connection
    // asks for. A controller and a relay pass all of them on to the worker
    // without reading them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum WorkerProtocol {
        // A ticket's connection to a process, a port, or a workspace.
        Attachment = "capsid-attachment-v3",

        // A service proxy's or a publisher's connection to a published port.
        Ingress = "capsid-service-ingress-v2",

        PrivateService = "capsid-private-service-v1",

        Edge = "capsid-edge-v1",

        // A request that a script host sends to an object whose shard's owner
        // runs on another worker.
        Durable = "capsid-durable-v1",

        // Requests from the worker of a shard's owner to the workers that keep
        // the shard's other replicas: a commit, a claim, or a whole object.
        Replica = "capsid-replica-v1",

        // Requests from the sequencer of a ledger to the other workers that
        // keep its segment log.
        Segment = "capsid-segment-v1",

        // Calls to a ledger's sequencer from a worker whose sandboxes bind it.
        Ledger = "capsid-ledger-v1",

        // Reads of a checkpoint's files from the worker that holds it, by a
        // worker that restores it, over one connection for the whole copy.
        Checkpoint = "capsid-checkpoint-v1",

        // The steps on the blobs of buckets that a worker holds.
        Blob = "capsid-blob-v1",
    }
}

impl WorkerProtocol {
    pub fn alpn(self) -> &'static [u8] {
        self.as_str().as_bytes()
    }

    pub fn parse(alpn: &[u8]) -> Option<Self> {
        Self::from_name(str::from_utf8(alpn).ok()?)
    }
}
