use capsid_host::StateRoot;
use capsid_model::RuntimeMode;
use capsid_runtime::testing::drivers;

use crate::{Host, Worker, WorkerConfig};

// A diagnostic worker over a fresh state directory with drivers that never run.
pub fn worker(state: &StateRoot) -> capsid_error::Result<Worker> {
    Worker::open(WorkerConfig::new(Host::new(
        state.clone(),
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
    )))
}
