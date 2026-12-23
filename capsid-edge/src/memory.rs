use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use capsid_core::{sync::lock, units::MIB};
use capsid_model::ProjectId;

use crate::refusal::Refusal;

// Requests to functions are read whole before the call is sent. This is how much
// of them an edge holds at once.
const MAX_HELD_BYTES: u64 = 512 * MIB;

// What one project can have of it, which is more than the largest request.
const MAX_PROJECT_BYTES: u64 = MAX_HELD_BYTES / 4;

// A request counts in these steps, so that small ones aren't free.
const STEP_BYTES: u64 = MIB / 16;

// The memory for request bodies on their way to a function.
#[derive(Clone, Default)]
pub(crate) struct Memory(Arc<Mutex<BTreeMap<ProjectId, u64>>>);

impl Memory {
    pub(crate) fn hold(&self, project: ProjectId) -> Held {
        Held {
            memory: self.clone(),
            project,
            bytes: 0,
        }
    }
}

// What one request takes, until it is dropped.
pub(crate) struct Held {
    memory: Memory,

    project: ProjectId,

    bytes: u64,
}

impl Held {
    pub(crate) fn grow(&mut self, length: u64) -> Result<(), Refusal> {
        let needed = length.next_multiple_of(STEP_BYTES);
        if needed <= self.bytes {
            return Ok(());
        }

        let more = needed - self.bytes;
        let mut held = lock(&self.memory.0);
        let all: u64 = held.values().sum();
        let project = held.get(&self.project).copied().unwrap_or_default();
        if all + more > MAX_HELD_BYTES || project + more > MAX_PROJECT_BYTES {
            return Err(Refusal::Busy);
        }

        held.insert(self.project, project + more);
        self.bytes = needed;
        Ok(())
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let mut held = lock(&self.memory.0);
        if let Some(bytes) = held.get_mut(&self.project) {
            *bytes -= self.bytes;
            if *bytes == 0 {
                held.remove(&self.project);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_project_leaves_memory_to_others() {
        let memory = Memory::default();
        let (greedy, other) = (ProjectId::new(), ProjectId::new());
        let mut first = memory.hold(greedy);
        assert!(first.grow(MAX_PROJECT_BYTES).is_ok());
        assert!(memory.hold(greedy).grow(1).is_err());
        assert!(memory.hold(other).grow(100 * MIB).is_ok());
        drop(first);
        assert!(memory.hold(greedy).grow(MAX_PROJECT_BYTES).is_ok());
        assert!(lock(&memory.0).is_empty());
    }
}
