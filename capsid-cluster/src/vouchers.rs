use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_identity::{Info, Opened, Vouched, Voucher};
use capsid_model::{NodeId, cluster::Role, time::UnixMillis};

use crate::private_services;

// What `voucher` allows `bearer`, unless the controller that signed it was
// removed since.
pub(crate) fn open<T: Vouched>(
    root: &StateRoot,
    cluster: &Info,
    voucher: &Voucher,
    bearer: Option<NodeId>,
) -> Result<T> {
    let Opened { grant, issuer } = voucher.open(cluster, bearer, UnixMillis::now())?;
    private_services::check_revoked(root, issuer, Role::Controller)?;
    Ok(grant)
}
