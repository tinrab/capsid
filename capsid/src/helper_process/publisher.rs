use std::path::Path;

use capsid_model::WorkloadId;

use crate::{cluster::ingress::Remotes, publication};
use capsid_error::Result;

pub(crate) fn run_publisher(root: &Path, workload: WorkloadId) -> Result<()> {
    publication::serve_publisher(root, workload, &Remotes)
}
