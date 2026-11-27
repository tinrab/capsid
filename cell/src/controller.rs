use std::{path::Path, time::Instant};

use cell_model::time::{BootTime, UnixMillis};

use crate::{error::Result, host, store::ControllerStore, worker::Worker};

pub(crate) struct Context<'a> {
    pub root: &'a Path,
    pub store: &'a mut ControllerStore,
    pub worker: &'a mut Worker,
    pub now: Instant,
    pub wall: UnixMillis,
    pub boot: BootTime,
}

impl<'a> Context<'a> {
    pub(crate) fn create(
        root: &'a Path,
        store: &'a mut ControllerStore,
        worker: &'a mut Worker,
    ) -> Result<Self> {
        Ok(Self {
            root,
            store,
            worker,
            now: Instant::now(),
            wall: UnixMillis::now(),
            boot: host::boot_time()?,
        })
    }
}
