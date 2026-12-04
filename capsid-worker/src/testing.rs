use std::path::Path;

use capsid_model::RuntimeMode;
use capsid_runtime::testing::drivers;

use crate::{Host, Worker, WorkerConfig};

// A diagnostic worker over a fresh state directory with drivers that never run.
pub fn worker(state: &Path) -> capsid_error::Result<Worker> {
    Worker::open(WorkerConfig::new(Host::new(
        state.to_owned(),
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
    )))
}
