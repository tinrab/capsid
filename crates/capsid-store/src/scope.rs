use capsid_model::{ProjectId, access::Principal};

// The rows whose project matches the ancestry pattern bound as `$glob`.
macro_rules! in_projects {
    ($glob:literal) => {
        $crate::scope::in_projects!("project", $glob)
    };
    ($column:literal, $glob:literal) => {
        concat!(
            $column,
            " IN (SELECT id FROM projects WHERE ancestry GLOB ",
            $glob,
            ")"
        )
    };
}

// The rows of the projects in scope, where `$glob` binds `Scope::glob`.
macro_rules! in_scope {
    ($glob:literal) => {
        $crate::scope::in_scope!("project", $glob)
    };
    ($column:literal, $glob:literal) => {
        concat!(
            $glob,
            " IS NULL OR ",
            $crate::scope::in_projects!($column, $glob)
        )
    };
}

pub(crate) use in_projects;
pub(crate) use in_scope;

// The projects a request sees.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Scope {
    // The controller's own work, and a caller on the cluster that selected
    // every project.
    #[default]
    All,

    Project(ProjectId),

    // A project and every project below it.
    Subtree(ProjectId),
}

impl Scope {
    // The project the request acts in, where its new records go; `None` for
    // every project.
    pub fn project(self) -> Option<ProjectId> {
        match self {
            Self::All => None,
            Self::Project(project) | Self::Subtree(project) => Some(project),
        }
    }

    // A pattern over `projects.ancestry` that matches the projects in scope,
    // or `None` for every project. Queries bind it as `?N` in `in_scope!("?N")`.
    pub(crate) fn glob(self) -> Option<String> {
        match self {
            Self::All => None,
            Self::Project(project) => Some(format!("*/{project}/")),
            Self::Subtree(project) => Some(format!("*/{project}/*")),
        }
    }
}

// Who a request acts for: what it sees, the project of the token that sent it,
// above which nothing is shown, and the principal its records name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requester {
    pub scope: Scope,

    pub home: Option<ProjectId>,

    pub actor: Option<Principal>,
}

impl Requester {
    // The controller's own work, which sees every project.
    pub fn controller() -> Self {
        Self {
            scope: Scope::All,
            home: None,
            actor: None,
        }
    }
}
