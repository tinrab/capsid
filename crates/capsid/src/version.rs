use std::process::ExitCode;

use capsid_error::Result;
use capsid_model::{
    api,
    release::{Formats, RELEASE},
    snapshot::SNAPSHOT_FORMAT,
    versions,
};
use capsid_protocol::builder;
use serde::Serialize;

use crate::output::Output;

const SCHEMA_VERSION: u32 = 2;

#[derive(Serialize)]
struct Report {
    schema_version: u32,

    version: &'static str,

    fault_injection: bool,

    formats: Formats,
}

// What this build reads and writes; a release records it in `release.json`.
pub(crate) fn formats() -> Formats {
    Formats {
        api: api::VERSION,
        cluster_protocol: versions::CLUSTER_PROTOCOL,
        store_schema: versions::STORE_SCHEMA,
        raft_log: versions::RAFT_LOG,
        state_record: versions::STATE_RECORD,
        checkpoint: versions::CHECKPOINT,
        snapshot: SNAPSHOT_FORMAT,
        artifact_cache: versions::ARTIFACT_CACHE,
        disk_record: versions::DISK_RECORD,
        segment_log: versions::SEGMENT_LOG,
        durable_storage: versions::DURABLE_STORAGE,
        offsite: versions::OFFSITE,
        guest_protocol: capsid_protocol::VERSION,
        builder_protocol: builder::VERSION,
        peer_network: capsid_p2p::VERSION,
        host_record: versions::HOST_RECORD,
        workspace_journal: capsid_protocol::WORKSPACE_JOURNAL,
        peer_identity: capsid_p2p::IDENTITY_VERSION,
        peer_memory: capsid_p2p::MEMORY_RESERVATION_VERSION,
    }
}

pub(crate) fn run(output: Output) -> Result<ExitCode> {
    let report = Report {
        schema_version: SCHEMA_VERSION,
        version: RELEASE,
        fault_injection: cfg!(feature = "fault-injection"),
        formats: formats(),
    };
    output.line(&report, format_args!("capsid {RELEASE}"))?;
    Ok(ExitCode::SUCCESS)
}
