use std::{path::Path, time::Duration};

use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_runtime::firecracker::{self, API_SOCKET};

// What the guest keeps of its free memory while the balloon is full, for its
// agent and what the kernel does meanwhile.
const KEPT_MIB: u64 = 64;

const INFLATE_TIMEOUT: Duration = Duration::from_secs(5);

const INFLATE_POLL_INTERVAL: Duration = Duration::from_millis(20);

// Takes the free memory of a guest whose programs stand still, so the capture
// finds zeros there instead of what the guest last had in it. A guest that
// gives less makes a larger checkpoint, and nothing worse.
pub(crate) fn take_free(vm: &Path, free_mib: u64) {
    let wanted = free_mib.saturating_sub(KEPT_MIB);
    if let Err(error) = inflate(vm, wanted) {
        diagnostic::warning!(
            "the guest's free memory stays in its checkpoint: {}",
            error.report()
        );
    }
}

fn inflate(vm: &Path, wanted_mib: u64) -> Result<()> {
    let api = vm.join(API_SOCKET);
    firecracker::set_balloon(&api, wanted_mib)?;
    capsid_core::poll_until(INFLATE_TIMEOUT, INFLATE_POLL_INTERVAL, || {
        Ok::<_, Error>((firecracker::balloon_mib(&api)? >= wanted_mib).then_some(()))
    })?;
    Ok(())
}

// Gives the guest its memory back once it runs again. One that is short of it
// sooner takes it from the balloon itself.
pub(crate) fn give_back(vm: &Path) -> Result<()> {
    Ok(firecracker::set_balloon(&vm.join(API_SOCKET), 0)?)
}
