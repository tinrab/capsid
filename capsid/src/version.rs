use std::{io::Write, process::ExitCode};

use capsid_error::Result;
use capsid_model::{api, release::Formats, snapshot::SNAPSHOT_FORMAT, versions};
use capsid_protocol::builder;
use serde::Serialize;

use crate::output::Output;

const SCHEMA_VERSION: u32 = 2;

// `scripts/release.py --version` builds a release of another version, for the
// suites that upgrade.
pub(crate) const VERSION: &str = match option_env!("CAPSID_RELEASE_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};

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
        preparation_storage: versions::PREPARATION_STORAGE,
        preparation_guard: versions::PREPARATION_GUARD,
        disk_record: versions::DISK_RECORD,
        segment_log: versions::SEGMENT_LOG,
        durable_storage: versions::DURABLE_STORAGE,
        guest_protocol: capsid_protocol::VERSION,
        builder_protocol: builder::VERSION,
        peer_network: capsid_p2p::VERSION,
        host_record: versions::HOST_RECORD,
        prepared_image: versions::PREPARED_IMAGE,
        container_image: versions::CONTAINER_IMAGE,
        workspace_journal: capsid_protocol::WORKSPACE_JOURNAL,
        peer_identity: capsid_p2p::IDENTITY_VERSION,
        peer_memory: capsid_p2p::MEMORY_RESERVATION_VERSION,
    }
}

pub(crate) fn run(output: Output) -> Result<ExitCode> {
    let report = Report {
        schema_version: SCHEMA_VERSION,
        version: VERSION,
        fault_injection: cfg!(feature = "fault-injection"),
        formats: formats(),
    };
    output.show(&report, |out| writeln!(out, "capsid {VERSION}"))?;
    Ok(ExitCode::SUCCESS)
}
