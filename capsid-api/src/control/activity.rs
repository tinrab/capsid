use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    access::{Grant, Role},
    activity::{DEFAULT_LIMIT, Entry, MAX_LIMIT, Query},
};
use capsid_store::controller::activity::Filter;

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

    // The caller's project, or every project for a cluster admin who selects
    // all of them. Below a project admin, only the caller's own requests.
    fn run(self, context: Context<'_>) -> Result<Vec<Entry>> {
        let own = matches!(
            self.caller.grant,
            Grant::Project { role, .. } if role < Role::Admin
        );
        let filter = Filter {
            project: self.caller.scope(),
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
    use capsid_model::{
        ProjectId, RequestId,
        access::{Grant, Principal, Role, TokenId},
        activity::{Entry, Query},
        project::{CreateRequest, Quota},
        time::UnixMillis,
    };

    use super::List;
    use crate::tokens::Caller;

    type TestResult<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    use capsid_controller::{Core, execute};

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
        }
    }

    fn caller(
        core: &Core,
        principal: &Principal,
        grant: Grant,
        selected: Option<ProjectId>,
    ) -> TestResult<Caller> {
        let project = match grant {
            Grant::Project { project, .. } => Some(core.store.get_project(project)?),
            Grant::Cluster => selected.map(|id| core.store.get_project(id)).transpose()?,
        };
        Ok(Caller {
            principal: principal.clone(),
            grant,
            project,
            expires_at: None,
        })
    }

    fn list(core: &mut Core, caller: Caller) -> capsid_error::Result<usize> {
        let query = Query::default();
        Ok(execute(List { caller, query }, core.context()?)?.len())
    }

    #[test]
    fn test_activity_shows_cluster_admins_everything_and_others_their_share() -> TestResult {
        let root = tempfile::tempdir()?;
        let mut core = capsid_controller::testing::core(&root.path().join("node"))?;
        let team = core
            .store
            .create_project(
                &CreateRequest {
                    request_id: RequestId::new(),
                    name: "team-a".into(),
                    quota: Quota::default(),
                    policy: None,
                },
                UnixMillis::from_ms(1),
            )?
            .id;
        let member = Principal::Token {
            id: TokenId::new(),
            name: "member".into(),
        };
        let admin = Principal::Token {
            id: TokenId::new(),
            name: "admin".into(),
        };
        core.store
            .record_activity(&entry(&Principal::Root, ProjectId::DEFAULT))?;
        core.store.record_activity(&entry(&member, team))?;
        core.store.record_activity(&entry(&admin, team))?;

        let every = caller(&core, &Principal::Root, Grant::Cluster, None)?;
        assert_eq!(list(&mut core, every)?, 3);
        let selected = caller(&core, &Principal::Root, Grant::Cluster, Some(team))?;
        assert_eq!(list(&mut core, selected)?, 2);
        let project_admin = Grant::Project {
            project: team,
            role: Role::Admin,
        };
        let project_admin = caller(&core, &admin, project_admin, None)?;
        assert_eq!(list(&mut core, project_admin)?, 2);
        let member_grant = Grant::Project {
            project: team,
            role: Role::Member,
        };
        let member = caller(&core, &member, member_grant, None)?;
        assert_eq!(list(&mut core, member)?, 1);
        Ok(())
    }
}
