use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_model::api::SshHostKey;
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

// The host key's public half, which needs no open keyring once it is made.
pub(crate) struct HostPublicKey;

impl Request for HostPublicKey {
    type Reply = SshHostKey;

    fn run(self, context: Context<'_>) -> Result<SshHostKey> {
        let public_key = context.store.ssh_host_public_key()?.ok_or_else(|| {
            Error::busy("the SSH host key is made once the keyring is open; see capsid keyring")
        })?;
        Ok(SshHostKey { public_key })
    }
}
