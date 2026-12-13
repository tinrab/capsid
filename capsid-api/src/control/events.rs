use capsid_controller::{Context, Request};
use capsid_error::Result;
use capsid_model::{
    access::{Action, ObjectKind, Verb},
    event::{DEFAULT_LIMIT, Kind, MAX_LIMIT, Page, Query},
};
use capsid_store::EventFilter;

use crate::tokens::Caller;

pub(crate) struct List {
    pub caller: Caller,

    pub query: Query,
}

impl Request for List {
    type Reply = Page;

    // The caller's scope, narrowed to the kinds the caller may read there;
    // a caller who may read none of them gets an empty page.
    fn run(self, context: Context<'_>) -> Result<Page> {
        let mut kinds = Vec::new();
        for kind in self.query.kinds()? {
            let read = Action::new(object_kind(kind), Verb::Read);
            if self.caller.holds_here(context.store, read, context.wall)? {
                kinds.push(kind);
            }
        }

        let filter = EventFilter {
            scope: self.caller.scope,
            after: self.query.after,
            kinds,
            name: self.query.name,
            limit: self.query.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
        };
        Ok(context.store.list_events(&filter)?)
    }
}

fn object_kind(kind: Kind) -> ObjectKind {
    match kind {
        Kind::Instance | Kind::Run => ObjectKind::Instance,
        Kind::Workload | Kind::JobRun => ObjectKind::Workload,
        Kind::Volume => ObjectKind::Volume,
        Kind::Durable | Kind::DurableShard => ObjectKind::Durable,
        Kind::LedgerSegment => ObjectKind::Ledger,
        Kind::JobGroup => ObjectKind::JobGroup,
        Kind::Function => ObjectKind::Function,
        Kind::Pool => ObjectKind::Pool,
        Kind::Route => ObjectKind::Route,
        Kind::Gpu => ObjectKind::Cluster,
        Kind::Budget => ObjectKind::Usage,
        Kind::Admission => ObjectKind::Hook,
    }
}

#[cfg(test)]
mod tests {
    use capsid_controller::{execute, testing};
    use capsid_core::testing::Result;
    use capsid_host::StateRoot;
    use capsid_model::{
        RequestId, Valid,
        access::{OPERATOR, VIEWER},
        event::{self, Kind, Query},
        project::CreateRequest,
        time::UnixMillis,
    };
    use capsid_store::Scope;
    use serde_json::json;

    use super::List;
    use crate::testing::caller;

    #[test]
    fn test_a_reader_sees_only_the_kinds_its_role_may_read() -> Result {
        let directory = tempfile::tempdir()?;
        let mut core = testing::core(&StateRoot::new(directory.path().join("node")))?;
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
        core.store.set_scope(Scope::Project(team));
        core.store.deploy_workload(
            RequestId::new(),
            Valid::create(serde_json::from_value(json!({
                "name": "web", "kind": "service", "image": "hello", "egress": "none",
            }))?)?,
            UnixMillis::now(),
        )?;
        let viewer = caller(&mut core.store, "viewer", team, VIEWER)?;
        let operator = caller(&mut core.store, "operator", team, OPERATOR)?;
        let query = Query {
            kinds: Some(Kind::Workload.to_string()),
            ..Query::default()
        };

        let seen = execute(
            List {
                caller: viewer,
                query: query.clone(),
            },
            core.context()?,
        )?;
        assert_ne!(seen.events, [] as [event::Event; 0]);
        assert!(seen.events.iter().all(|event| event.kind == Kind::Workload));
        let hidden = execute(
            List {
                caller: operator,
                query,
            },
            core.context()?,
        )?;
        assert_eq!(hidden.events, [] as [event::Event; 0]);
        assert_eq!(hidden.next, seen.next);
        Ok(())
    }
}
