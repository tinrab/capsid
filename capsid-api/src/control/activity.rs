use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    access::{Action, ObjectKind, Verb},
    activity::{DEFAULT_LIMIT, Entry, MAX_LIMIT, Query},
};
use capsid_store::Filter;

use crate::tokens::Caller;

pub(crate) struct Record {
    pub entry: Entry,
}

impl Request for Record {
    type Reply = ();

    // A follower refuses the mutation itself, so only the leader has
    // something to record.
    fn run(self, context: Context<'_>) -> Result<()> {
        if context.store.is_leader() {
            context.store.record_activity(&self.entry)?;
        }
        Ok(())
    }
}

pub(crate) struct List {
    pub caller: Caller,

    pub query: Query,
}

impl Request for List {
    type Reply = Vec<Entry>;

    // The caller's project, or every project for a caller who selects all of
    // them. Without `activity.read` there, only the caller's own requests.
    fn run(self, context: Context<'_>) -> Result<Vec<Entry>> {
        let read = Action::new(ObjectKind::Activity, Verb::Read);
        let own = !self.caller.holds_here(context.store, read, context.wall)?;
        let filter = Filter {
            scope: self.caller.scope,
            token: self.query.token,
            principal: own.then(|| self.caller.principal.clone()),
            since: self.query.since,
            limit: self.query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
        };
        Ok(context.store.list_activity(&filter)?)
    }
}

#[cfg(test)]
mod tests {
    use capsid_controller::{Core, execute, testing};
    use capsid_core::testing::Result;
    use capsid_host::StateRoot;
    use capsid_model::{
        ProjectId, RequestId,
        access::{ADMIN, MEMBER, Principal},
        activity::{Entry, Query},
        project::CreateRequest,
        time::UnixMillis,
    };
    use capsid_store::Scope;

    use super::List;
    use crate::{
        testing::{caller, root},
        tokens::Caller,
    };

    fn entry(principal: &Principal, project: ProjectId) -> Entry {
        Entry {
            sequence: 0,
            at: UnixMillis::from_ms(1),
            principal: principal.clone(),
            project: Some(project),
            project_name: None,
            method: "POST".into(),
            route: "/v1/volumes".into(),
            path: "/v1/volumes".into(),
            request_id: None,
            status: 200,
            category: None,
            peer: None,
        }
    }

    fn scoped_root(core: &Core, selected: Option<ProjectId>) -> Result<Caller> {
        Ok(Caller {
            scope: selected.map_or(Scope::All, Scope::Project),
            project: selected.map(|id| core.store.find_project(id)).transpose()?,
            terms: selected
                .map(|id| core.store.project_terms(id))
                .transpose()?,
            ..root()
        })
    }

    fn list(core: &mut Core, caller: Caller) -> capsid_error::Result<usize> {
        let query = Query::default();
        Ok(execute(List { caller, query }, core.context()?)?.len())
    }

    #[test]
    fn test_activity_shows_readers_everything_and_others_their_own() -> Result {
        let root_directory = tempfile::tempdir()?;
        let mut core = testing::core(&StateRoot::new(root_directory.path().join("node")))?;
        let team = core
            .store
            .create_project(
                &CreateRequest {
                    request_id: RequestId::new(),
                    path: "team-a".into(),
                    kind: None,
                    profile: None,
                    labels: Default::default(),
                },
                UnixMillis::from_ms(1),
            )?
            .id;
        let member = caller(&mut core.store, "member", team, MEMBER)?;
        let admin = caller(&mut core.store, "admin", team, ADMIN)?;
        core.store
            .record_activity(&entry(&Principal::Root, ProjectId::DEFAULT))?;
        core.store
            .record_activity(&entry(&member.principal, team))?;
        core.store.record_activity(&entry(&admin.principal, team))?;

        let every = scoped_root(&core, None)?;
        assert_eq!(list(&mut core, every)?, 3);
        let selected = scoped_root(&core, Some(team))?;
        assert_eq!(list(&mut core, selected)?, 2);
        assert_eq!(list(&mut core, admin)?, 2);
        assert_eq!(list(&mut core, member)?, 1);
        Ok(())
    }
}
