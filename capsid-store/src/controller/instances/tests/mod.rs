mod copies;
mod creation;
mod lifecycle;

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DesiredState, InstanceId, Launch, NamedCreation, ObservedState, OperationKind,
    OperationState, RequestId, RunSpec, StartupStage,
    logs::{LOG_CAPACITY, LogStream, RetainedLog},
    project::Limit,
    standby::Standby,
    time::UnixMillis,
    worker::{CleanupState, WorkerRecord},
};
use capsid_worker_journal::WorkerJournal;

use crate::{
    controller::*,
    testing::{self, spec, valid_name},
};

fn named(name: &str) -> Result<NamedCreation> {
    Ok(NamedCreation {
        run: RunSpec {
            name: valid_name(name),
            auto_remove: false,
            sleep_after_ms: None,
            standby: Standby::None,
            standby_every_ms: None,
            launch: Launch::new("local-name".to_owned()),
        },
        manifest: capsid_protocol::ContentDigest::read(b"original manifest".as_slice())?,
    })
}
