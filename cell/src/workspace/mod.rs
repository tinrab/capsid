pub(crate) mod controller;
pub(crate) mod data;
pub(crate) mod gateway;
pub(crate) mod storage;

use cell_model::{Instance, ObservedState, StartupStage};
pub(crate) use controller::Controller;

pub(crate) fn client_ready(instance: &Instance) -> bool {
    matches!(
        instance.observed,
        ObservedState::Running { .. }
            | ObservedState::Pending {
                stage: StartupStage::Workspaces,
                ..
            }
    )
}

pub const STORAGE_TARGET: &str = "/storage";

pub const MAX_WORKSPACES: usize = 512;

pub const MAX_NEW_REQUESTS: usize = 4096;

pub const MAX_REQUESTS: usize = 3 * MAX_NEW_REQUESTS;

pub const METADATA_BYTES: u64 = 4 * 1024 * 1024;
