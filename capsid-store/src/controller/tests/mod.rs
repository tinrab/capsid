mod creation;
mod lifecycle;
mod run_intent;
mod volumes;

use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, DesiredState, Launch, NamedCreation, NodeId, ObservedState, OperationKind,
    OperationState, PreparationId, RequestId, RunSpec, Source, StartupStage, VolumeMount,
    VolumeMountRequest,
    logs::{COMPLETION_RETENTION, LOG_CAPACITY, LogStream, RetainedLog},
    run::RunSource,
    volume,
    worker::{CleanupState, WorkerRecord},
};
use capsid_worker_journal::WorkerJournal;

use crate::{
    controller::*,
    testing::{self, Result, spec, valid_name},
};

fn named(name: &str) -> Result<NamedCreation> {
    Ok(NamedCreation {
        run: RunSpec {
            name: valid_name(name),
            auto_remove: false,
            launch: Launch::new(Source::Image("local-name".to_owned())),
        },
        manifest: capsid_protocol::ContentDigest::read(b"original manifest".as_slice())?,
    })
}
