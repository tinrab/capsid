use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};

use capsid_model::ProjectId;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::ApiState;
use crate::error::{Error, Result};

// A project without a session quota gets half of the daemon's streaming
// slots, so one project cannot hold every one.
const DEFAULT_PROJECT_SESSIONS: u64 = (capsid_protocol::session::MAX_ACTIVE / 2) as u64;

// Open exec, TCP, copy, and upload sessions per project on this daemon.
#[derive(Default)]
pub(crate) struct Sessions {
    open: Mutex<HashMap<ProjectId, u64>>,
}

impl Sessions {
    pub(crate) fn open(&self, project: ProjectId) -> u64 {
        let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        open.get(&project).copied().unwrap_or(0)
    }

    fn take(self: &Arc<Self>, project: ProjectId, limit: u64) -> Option<Slot> {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let count = open.entry(project).or_insert(0);
        if *count >= limit {
            return None;
        }

        *count += 1;
        Some(Slot {
            sessions: Arc::clone(self),
            project,
        })
    }
}

struct Slot {
    sessions: Arc<Sessions>,
    project: ProjectId,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut open = self
            .sessions
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = open.get_mut(&self.project) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                open.remove(&self.project);
            }
        }
    }
}

// A session's place in the daemon-wide limit and in its project's.
pub(crate) struct Permit {
    _global: OwnedSemaphorePermit,
    _project: Option<Slot>,
}

impl ApiState {
    pub(crate) fn session(&self, global: &Arc<Semaphore>, what: &str) -> Result<Permit> {
        let global = Arc::clone(global)
            .try_acquire_owned()
            .map_err(|_| Error::busy(format!("{what} limit reached")))?;
        // The default project and callers across every project share only the
        // daemon-wide limit.
        let project = match &self.caller()?.project {
            Some(project) if !project.is_default() => {
                let limit = project
                    .quota
                    .sessions
                    .map_or(DEFAULT_PROJECT_SESSIONS, u64::from);
                let slot = self.open_sessions.take(project.id, limit).ok_or_else(|| {
                    Error::quota(format!(
                        "project {} has {limit} sessions open, its limit",
                        project.name
                    ))
                })?;
                Some(slot)
            }
            _ => None,
        };
        Ok(Permit {
            _global: global,
            _project: project,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_project_holds_at_most_its_limit_and_closing_frees_a_slot() {
        let sessions = Arc::new(Sessions::default());
        let (team, other) = (ProjectId::new(), ProjectId::new());
        let first = sessions.take(team, 2);
        let second = sessions.take(team, 2);
        assert!(first.is_some() && second.is_some());
        assert!(sessions.take(team, 2).is_none());
        assert!(sessions.take(other, 2).is_some());
        drop(first);
        assert_eq!(sessions.open(team), 1);
        assert!(sessions.take(team, 2).is_some());
    }
}
