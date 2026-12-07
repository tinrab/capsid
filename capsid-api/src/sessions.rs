use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use capsid_error::{Error, Result};
use capsid_host::lock;
use capsid_model::{ProjectId, project::Limit};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::ApiState;

// Open exec, TCP, copy, and upload sessions on this daemon, counted at every
// project on the path to the one they are in.
#[derive(Default)]
pub(crate) struct Sessions {
    open: Mutex<HashMap<ProjectId, u64>>,
}

impl Sessions {
    // The sessions open in the project and below it.
    pub(crate) fn open(&self, project: ProjectId) -> u64 {
        let open = lock(&self.open);
        open.get(&project).copied().unwrap_or(0)
    }

    // A session at every level, or the index of the first level that is at
    // its limit.
    fn take(self: &Arc<Self>, levels: &[(ProjectId, Option<u64>)]) -> Result<Slot, usize> {
        let mut open = lock(&self.open);
        if let Some(full) = levels.iter().position(|(project, limit)| {
            limit.is_some_and(|limit| open.get(project).copied().unwrap_or(0) >= limit)
        }) {
            return Err(full);
        }

        for (project, _) in levels {
            *open.entry(*project).or_insert(0) += 1;
        }
        Ok(Slot {
            sessions: Arc::clone(self),
            projects: levels.iter().map(|(project, _)| *project).collect(),
        })
    }
}

struct Slot {
    sessions: Arc<Sessions>,
    projects: Vec<ProjectId>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut open = lock(&self.sessions.open);
        for project in &self.projects {
            if let Some(count) = open.get_mut(project) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    open.remove(project);
                }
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
        // Callers across every project, and `default` without a session
        // quota, share only the daemon-wide limit.
        let caller = self.caller()?;
        let project = match &caller.terms {
            Some(terms) => {
                let levels: Vec<(ProjectId, Option<u64>)> = terms
                    .levels
                    .iter()
                    .enumerate()
                    .map(|(index, level)| {
                        let limit = terms.level_limit(index, Limit::Sessions);
                        (level.project, limit.map(|bound| bound.value))
                    })
                    .collect();
                let slot = self.open_sessions.take(&levels).map_err(|full| {
                    let limit = levels[full].1.unwrap_or_default();
                    let who = terms.levels[full].path.as_ref().map_or_else(
                        || "a parent project".to_owned(),
                        |path| format!("project {path}"),
                    );
                    Error::quota(format!("{who} has {limit} sessions open, its limit"))
                })?;
                Some(slot)
            }
            None => None,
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
        let first = sessions.take(&[(team, Some(2))]);
        let second = sessions.take(&[(team, Some(2))]);
        assert!(first.is_ok() && second.is_ok());
        assert_eq!(sessions.take(&[(team, Some(2))]).err(), Some(0));
        assert!(sessions.take(&[(other, Some(2))]).is_ok());
        drop(first);
        assert_eq!(sessions.open(team), 1);
        assert!(sessions.take(&[(team, Some(2))]).is_ok());
    }

    #[test]
    fn test_a_session_counts_at_every_level_and_a_full_parent_refuses_it() {
        let sessions = Arc::new(Sessions::default());
        let (parent, shop, blog) = (ProjectId::new(), ProjectId::new(), ProjectId::new());
        let first = sessions.take(&[(parent, Some(2)), (shop, None)]);
        let second = sessions.take(&[(parent, Some(2)), (blog, Some(5))]);
        assert!(first.is_ok() && second.is_ok());
        assert_eq!(sessions.open(parent), 2);
        assert_eq!(sessions.open(shop), 1);
        assert_eq!(
            sessions.take(&[(parent, Some(2)), (blog, Some(5))]).err(),
            Some(0)
        );
        // The refused session took no place in `blog`.
        assert_eq!(sessions.open(blog), 1);
        drop(second);
        assert_eq!((sessions.open(parent), sessions.open(blog)), (1, 0));
    }
}
