use cell_model::{
    access::{Grant, Role},
    activity::{DEFAULT_LIMIT, Entry, MAX_LIMIT, Query},
};
use cell_store::controller::activity::Filter;

use crate::{
    access::Caller,
    controller::{Context, Request},
    error::{Error, Result},
};

pub(crate) struct Record {
    pub(crate) entry: Entry,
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
    pub(crate) caller: Caller,

    pub(crate) query: Query,
}

impl Request for List {
    type Reply = Vec<Entry>;

    // Cluster admins read every project; a project admin reads the project;
    // anyone else reads only their own requests.
    fn run(self, context: Context<'_>) -> Result<Vec<Entry>> {
        let named = self
            .query
            .project
            .as_deref()
            .map(|name| context.store.find_project(name))
            .transpose()?;
        let mut filter = Filter {
            project: named.as_ref().map(|project| project.id),
            token: self.query.token,
            principal: None,
            since: self.query.since,
            limit: self.query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
        };
        if let Grant::Project { project, role } = self.caller.grant {
            if named.is_some_and(|named| named.id != project) {
                return Err(Error::denied(
                    "a project token reads only its own project's activity",
                ));
            }

            filter.project = Some(project);
            if role < Role::Admin {
                filter.principal = Some(self.caller.principal.clone());
            }
        }
        Ok(context.store.list_activity(&filter)?)
    }
}

#[cfg(test)]
mod tests {
    use cell_model::{
        Category, ProjectId, RequestId,
        access::{Grant, Principal, Role, TokenId},
        activity::{Entry, Query},
        project::{CreateRequest, Quota},
        time::UnixMillis,
    };

    use super::List;
    use crate::{
        access::Caller,
        controller::{Core, execute},
        testing,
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
            status: 200,
            category: None,
        }
    }

    fn caller(core: &Core, principal: &Principal, grant: Grant) -> testing::Result<Caller> {
        let project = match grant {
            Grant::Project { project, .. } => Some(core.store.get_project(project)?),
            Grant::Cluster => None,
        };
        Ok(Caller {
            principal: principal.clone(),
            grant,
            project,
            expires_at: None,
        })
    }

    fn list(core: &mut Core, caller: Caller, project: Option<&str>) -> crate::error::Result<usize> {
        let query = Query {
            project: project.map(str::to_owned),
            ..Query::default()
        };
        Ok(execute(List { caller, query }, core.context()?)?.len())
    }

    #[test]
    fn test_activity_shows_cluster_admins_everything_and_others_their_share() -> testing::Result {
        let root = tempfile::tempdir()?;
        let mut core = testing::core(&root.path().join("node"))?;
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

        let cluster = caller(&core, &Principal::Root, Grant::Cluster)?;
        assert_eq!(list(&mut core, cluster.clone(), None)?, 3);
        assert_eq!(list(&mut core, cluster, Some("team-a"))?, 2);
        let project_admin = Grant::Project {
            project: team,
            role: Role::Admin,
        };
        let project_admin = caller(&core, &admin, project_admin)?;
        assert_eq!(list(&mut core, project_admin.clone(), None)?, 2);
        assert!(matches!(
            list(&mut core, project_admin, Some("default")).map_err(|error| error.category()),
            Err(Category::PermissionDenied)
        ));
        let member_grant = Grant::Project {
            project: team,
            role: Role::Member,
        };
        let member = caller(&core, &member, member_grant)?;
        assert_eq!(list(&mut core, member, None)?, 1);
        Ok(())
    }
}
