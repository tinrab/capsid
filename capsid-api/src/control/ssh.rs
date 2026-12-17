use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_store::HostKey as StoredKey;

// The SSH gateway's host key; `None` while the keyring is sealed or before
// the leader has made it.
pub(crate) struct HostKey;

impl Request for HostKey {
    type Reply = Option<StoredKey>;

    fn run(self, context: Context<'_>) -> Result<Option<StoredKey>> {
        if context.keyring.is_sealed() {
            return Ok(None);
        }

        Ok(context.store.ssh_host_key(context.keyring)?)
    }
}
