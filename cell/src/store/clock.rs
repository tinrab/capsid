use std::sync::Mutex;

use cell_model::time::{BootTime, UnixMillis};

use super::StoreError;
use crate::host;

#[derive(Default)]
pub(crate) struct Clock {
    fixed: Mutex<Option<(BootTime, UnixMillis)>>,
}

impl Clock {
    pub(crate) fn boot_time(&self) -> Result<BootTime, StoreError> {
        match &*host::lock(&self.fixed) {
            Some((boot, _)) => Ok(boot.clone()),
            None => Ok(host::boot_time()?),
        }
    }

    pub(crate) fn wall(&self) -> UnixMillis {
        match &*host::lock(&self.fixed) {
            Some((_, wall)) => *wall,
            None => UnixMillis::now(),
        }
    }

    #[cfg(test)]
    pub(crate) fn fix(&self, boot: BootTime, wall: UnixMillis) {
        *host::lock(&self.fixed) = Some((boot, wall));
    }
}
