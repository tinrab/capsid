use capsid_model::time::BootId;
use serde::{Deserialize, Serialize};

// A moment on this host's clock, which counts from its boot. Another host
// can't compare it with its own, so replicated records hold `UnixMillis`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootTime {
    pub boot_id: BootId,

    pub ms: u64,
}

impl BootTime {
    pub fn after(&self, delay_ms: u64) -> Self {
        Self {
            boot_id: self.boot_id,
            ms: self.ms.saturating_add(delay_ms),
        }
    }

    // Whether this moment is in the past of the same boot.
    pub fn reached_by(&self, boot: &Self) -> bool {
        self.boot_id == boot.boot_id && self.ms <= boot.ms
    }

    // A deadline from another boot has also passed: the clock it counted on is gone.
    pub fn expired_by(&self, boot: &Self) -> bool {
        self.boot_id != boot.boot_id || self.ms <= boot.ms
    }
}
