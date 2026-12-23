use capsid_core::testing::Result;
use capsid_model::{
    ProjectId, RequestId, TokenId,
    access::{Object, Principal, Relationship, Subject, Token},
    profile::{Level, Profile, Terms},
    project::Project,
    testing::valid_name,
    time::UnixMillis,
};
use capsid_store::{ControllerStore, Scope};

use crate::tokens::Caller;

// The owner of the daemon's Unix socket, acting in the default project.
pub(crate) fn root() -> Caller {
    let project = Project::default_project(UnixMillis::from_ms(0));
    let terms = Terms {
        project: project.path.clone(),
        levels: vec![Level {
            project: project.id,
            path: Some(project.path.clone()),
            profile: Some(Profile::unrestricted()),
            restriction: project.restriction.clone(),
        }],
    };
    Caller {
        principal: Principal::Root,
        subject: None,
        groups: Vec::new(),
        home: None,
        scope: Scope::Project(project.id),
        terms: Some(terms),
        project: Some(project),
        expires_at: None,
    }
}

// A caller acting in `project` through a token that holds `role` there.
pub(crate) fn caller(
    store: &mut ControllerStore,
    name: &str,
    project: ProjectId,
    role: &str,
) -> Result<Caller> {
    let id = TokenId::new();
    let token = Token {
        id,
        name: valid_name(name),
        project: Some(project),
        project_name: None,
        created_at: UnixMillis::from_ms(0),
        expires_at: UnixMillis::from_ms(u64::MAX),
        created_by: Principal::Root,
        revoked_at: None,
    };
    let relationship = Relationship {
        object: Object::project(project),
        project: Some(project),
        object_name: None,
        role: valid_name(role),
        subject: Subject::Token { id },
        subject_name: None,
        created_at: UnixMillis::from_ms(0),
        created_by: Principal::Root,
        expires_at: None,
    };
    store.create_token(RequestId::new(), &token, name, Some(&relationship))?;
    Ok(Caller {
        principal: Principal::Token {
            id,
            name: name.into(),
        },
        subject: Some(Subject::Token { id }),
        groups: Vec::new(),
        home: Some(project),
        scope: Scope::Project(project),
        project: Some(store.find_project(project)?),
        terms: Some(store.project_terms(project)?),
        expires_at: None,
    })
}
