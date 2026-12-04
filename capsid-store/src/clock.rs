use std::sync::Mutex;

use capsid_model::time::{BootTime, UnixMillis};

use super::StoreError;

#[derive(Default)]
pub struct Clock {
    fixed: Mutex<Option<(BootTime, UnixMillis)>>,
}

impl Clock {
    pub fn boot_time(&self) -> Result<BootTime, StoreError> {
        match &*capsid_host::lock(&self.fixed) {
            Some((boot, _)) => Ok(boot.clone()),
            None => Ok(capsid_host::boot_time()?),
        }
    }

    pub fn wall(&self) -> UnixMillis {
        match &*capsid_host::lock(&self.fixed) {
            Some((_, wall)) => *wall,
            None => UnixMillis::now(),
        }
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn fix(&self, boot: BootTime, wall: UnixMillis) {
        *capsid_host::lock(&self.fixed) = Some((boot, wall));
    }
}
