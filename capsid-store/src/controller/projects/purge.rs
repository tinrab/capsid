use capsid_database::Result;
use capsid_model::{ProjectId, project::Project, time::UnixMillis};

use crate::{
    controller::{
        ControllerStore,
        projects::{contents, delete, find, save},
    },
    scope::Scope,
};

impl ControllerStore {
    // Asks for the removal of what is left in each project being purged, in
    // an order that lets each removal's own checks pass, and removes a project
    // once nothing is left in it. A removal the store refuses is asked for
    // again on the next pass. Returns the projects removed.
    pub fn advance_project_removals(&mut self, now: UnixMillis) -> Result<Vec<Project>> {
        let scope = self.scope;
        let mut removed = Vec::new();
        for project in self.list_removing_projects()? {
            self.set_scope(Scope::Project(project.id));
            let advanced = self.advance_removal(&project, now);
            self.set_scope(scope);
            if let Some(project) = advanced? {
                removed.push(project);
            }
        }
        Ok(removed)
    }

    fn advance_removal(&mut self, project: &Project, now: UnixMillis) -> Result<Option<Project>> {
        let Some(removal) = &project.removal else {
            return Ok(None);
        };

        let blocked = contents::purge(self, project.id, removal.request_id, now)?;
        self.settle_removal(project.id, blocked)
    }

    // Removes the project once nothing is left in it; otherwise records why
    // the pass could not remove everything.
    fn settle_removal(
        &mut self,
        project: ProjectId,
        blocked: Option<String>,
    ) -> Result<Option<Project>> {
        let tx = self.connection.write()?;
        let mut current = find(&tx, project)?;
        if contents::remaining(&tx, project)?.is_empty() {
            delete(&tx, project)?;
            tx.commit()?;
            return Ok(Some(current));
        }

        let Some(removal) = &mut current.removal else {
            return Ok(None);
        };
        if removal.blocked != blocked {
            removal.blocked = blocked;
            save(&tx, &current)?;
            tx.commit()?;
        }
        Ok(None)
    }
}
