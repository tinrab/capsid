use std::{io::Write, process::ExitCode};

use capsid_error::Result;
use capsid_model::{api, versions};
use serde::Serialize;

use crate::output::Output;

const SCHEMA_VERSION: u32 = 1;

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Serialize)]
struct Report {
    schema_version: u32,
    version: &'static str,
    fault_injection: bool,
    api_version: u32,
    cluster_protocol_version: u32,
    state_version: u32,
    guest_protocol_version: u32,
    peer_network_version: u32,
}

pub(crate) fn run(output: Output) -> Result<ExitCode> {
    let report = Report {
        schema_version: SCHEMA_VERSION,
        version: VERSION,
        fault_injection: cfg!(feature = "fault-injection"),
        api_version: api::VERSION,
        cluster_protocol_version: versions::CLUSTER_PROTOCOL,
        state_version: versions::STATE_RECORD,
        guest_protocol_version: capsid_protocol::VERSION,
        peer_network_version: capsid_p2p::VERSION,
    };
    output.show(&report, |out| writeln!(out, "capsid {VERSION}"))?;
    Ok(ExitCode::SUCCESS)
}
