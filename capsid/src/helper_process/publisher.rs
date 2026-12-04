use std::path::Path;

use capsid_model::WorkloadId;

use crate::{cluster::ingress::Remotes, error::Result, publication};

pub(crate) fn run_publisher(root: &Path, workload: WorkloadId) -> Result<()> {
    publication::serve_publisher(root, workload, &Remotes)
}
