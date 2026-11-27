use std::sync::Mutex;

use cell_model::time::{BootTime, UnixMillis};

use super::StoreError;

#[derive(Default)]
pub struct Clock {
    fixed: Mutex<Option<(BootTime, UnixMillis)>>,
}

impl Clock {
    pub fn boot_time(&self) -> Result<BootTime, StoreError> {
        match &*cell_host::lock(&self.fixed) {
            Some((boot, _)) => Ok(boot.clone()),
            None => Ok(cell_host::boot_time()?),
        }
    }

    pub fn wall(&self) -> UnixMillis {
        match &*cell_host::lock(&self.fixed) {
            Some((_, wall)) => *wall,
            None => UnixMillis::now(),
        }
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn fix(&self, boot: BootTime, wall: UnixMillis) {
        *cell_host::lock(&self.fixed) = Some((boot, wall));
    }
}
