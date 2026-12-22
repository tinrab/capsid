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
            boot_id: self.boot_id.clone(),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_deadline_ends_with_its_boot() {
        let boot = BootTime {
            boot_id: "one".into(),
            ms: 1000,
        };
        let due = boot.after(1000);
        assert!(!due.expired_by(&boot));
        assert!(due.expired_by(&boot.after(1000)));
        assert!(due.expired_by(&BootTime {
            boot_id: "two".into(),
            ms: 1
        }));
    }
}
