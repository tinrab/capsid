use std::{path::Path, time::Instant};

use cell_model::restart::BootTime;

use crate::{error::Result, host, store::ControllerStore, worker::Worker};

pub(crate) struct Context<'a> {
    pub root: &'a Path,
    pub store: &'a mut ControllerStore,
    pub worker: &'a mut Worker,
    pub now: Instant,
    pub unix_ms: u64,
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
            unix_ms: host::unix_millis()?,
            boot: host::boot_time()?,
        })
    }
}
