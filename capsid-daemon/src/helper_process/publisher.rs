use std::path::Path;

use capsid_model::WorkloadId;

use capsid_error::Result;
use capsid_proxy::ingress::Remotes;
use capsid_publication as publication;

pub(crate) fn run_publisher(root: &Path, workload: WorkloadId) -> Result<()> {
    publication::serve_publisher(root, workload, &Remotes)
}
