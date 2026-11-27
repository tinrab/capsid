mod creation;
mod lifecycle;
mod remote_history;
mod run_intent;
mod volumes;

use cell_host::StateLayout;
use cell_model::{
    AttemptId, DesiredState, Launch, NamedCreation, NodeId, ObservedState, OperationKind,
    OperationState, PreparationId, RequestId, RunSpec, Source, StartupStage, VolumeMount,
    VolumeMountRequest, volume,
};

use super::*;
use crate::{
    logs::{COMPLETION_RETENTION, LOG_CAPACITY, LogStream, RetainedLog},
    runs::RunSource,
    store::WorkerJournal,
    testing::{self, Result, spec, valid_name},
    worker::{CleanupState, WorkerRecord},
};

fn named(name: &str) -> Result<NamedCreation> {
    Ok(NamedCreation {
        run: RunSpec {
            name: valid_name(name),
            auto_remove: false,
            launch: Launch::new(Source::Image("local-name".to_owned())),
        },
        manifest: cell_protocol::ContentDigest::read(b"original manifest".as_slice())?,
    })
}
