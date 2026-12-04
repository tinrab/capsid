use std::path::Path;

use capsid_database::{Result, schema};
use capsid_host::StateLayout;

use crate::validate;

// A worker journal bound to a controller authority must sit next to that
// authority's history, or the node would start against another controller.
pub fn check_controller_binding(root: &Path) -> Result<()> {
    let Some(connection) = schema::open_read_only(&root.worker_db())? else {
        return Ok(());
    };
    if let Some(epoch) = validate(&connection)? {
        capsid_authority::check_bound_epoch(&root.controller_db(), &epoch)?;
    }
    Ok(())
}
