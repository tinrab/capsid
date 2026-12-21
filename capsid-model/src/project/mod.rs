mod policy;
mod quota;

use std::{
    collections::{BTreeMap, BTreeSet},
    result,
};

use capsid_core::{is_default, named_enum};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{
    InstanceId, ProjectId, RequestId,
    access::Principal,
    cluster::Labels,
    edge,
    error::{Error, Result},
    name::NameRule,
    profile::{self, Restriction, Terms},
    script::HostSettings,
    time::UnixMillis,
};

pub use self::{
    policy::{
        ANY_DESTINATION, DEFAULT_NETWORK_MIB, EgressMode, MAX_NETWORK_MIB, PUBLIC_DESTINATION,
        Policy, PortRange, validate_destinations,
    },
    quota::{
        Budget, DEFAULT_SHARE, Limit, MAX_BUDGETS, Measure, Overrun, Period, Quota, Shortfall,
        Usage, parse_mib, queue_refusal, queue_share,
    },
};

pub const DEFAULT: &str = "default";

pub const MAX_PROJECTS: u64 = 16_384;

// The most projects on a path from the cluster down, the project included.
pub const MAX_DEPTH: usize = 5;

const MAX_DOMAINS: usize = 64;

pub const PROJECT_NAME: NameRule = NameRule::dns_label(
    "project names require 1 to 63 lowercase letters, digits, or hyphens and start and end with a letter or digit",
);

pub const PROJECT_KIND: NameRule = NameRule::dns_label(
    "a project kind requires 1 to 63 lowercase letters, digits, or hyphens and starts and ends with a letter or digit",
);

// The names of a project path, each checked, at most `MAX_DEPTH` of them.
pub fn path_names(path: &str) -> Result<Vec<&str>> {
    let names: Vec<&str> = path.split('/').collect();
    if names.len() > MAX_DEPTH {
        return Err(Error::invalid(format!(
            "a project path has at most {MAX_DEPTH} names"
        )));
    }

    for name in &names {
        PROJECT_NAME.validate(name)?;
    }
    Ok(names)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Project {
    pub id: ProjectId,

    // Unique among its siblings.
    pub name: String,

    // The names from the top down to this project, such as `x/acme/shop`.
    // A caller sees it from its own project down.
    pub path: String,

    // `None` for a project at the top of the tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ProjectId>,

    // What the platform above calls this level, such as `team` or `app`;
    // Capsid never reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,

    // A profile of its parent, or of the cluster at the top. A project below
    // the top without one takes its ancestors' terms unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,

    // What the project's own admins set inside the profile.
    #[serde(default, skip_serializing_if = "Restriction::is_empty")]
    pub restriction: Restriction,

    // Domains that its parent gave it, such as one that a customer owns. Its
    // routes may have these names and those below them.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub domains: BTreeSet<String>,

    // The provider's own records, such as a customer or a plan.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspension: Option<Suspension>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removal: Option<Removal>,

    // How the script host runs while the project has scripts.
    #[serde(default, skip_serializing_if = "is_default")]
    pub script_host: HostSettings,

    // Who created it through the API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub created_at: UnixMillis,
}

impl Project {
    pub fn default_project(created_at: UnixMillis) -> Self {
        Self {
            id: ProjectId::DEFAULT,
            name: DEFAULT.to_owned(),
            path: DEFAULT.to_owned(),
            parent: None,
            kind: None,
            profile: Some(profile::UNRESTRICTED.to_owned()),
            restriction: Restriction::default(),
            domains: BTreeSet::new(),
            labels: Labels::default(),
            suspension: None,
            removal: None,
            script_host: HostSettings::default(),
            created_by: None,
            created_at,
        }
    }

    pub fn is_default(&self) -> bool {
        self.id == ProjectId::DEFAULT
    }

    // How deep the project is: 1 at the top.
    pub fn depth(&self) -> usize {
        self.path.split('/').count()
    }
}

// A suspended project admits no new compute; resume starts the instances
// that suspension stopped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Suspension {
    pub at: UnixMillis,

    // Why the controller suspended it; `None` when an operator did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    // When the spent budget's period ends, and the suspension with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<UnixMillis>,

    pub stopped: Vec<InstanceId>,
}

// A project being purged admits nothing new while the controller removes
// everything in it, then the project itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Removal {
    pub request_id: RequestId,

    pub started_at: UnixMillis,

    // Why the last pass could not remove something; it tries again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,

    // Removes everything in the project first, instead of refusing while it
    // holds anything.
    #[serde(default, skip_serializing_if = "is_default")]
    pub purge: bool,
}

// What suspend or resume did, with the instances it could not stop or start.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Transition {
    pub project: Project,

    pub changed: Vec<String>,

    pub skipped: Vec<Skipped>,
}

impl Transition {
    // A project already in the state asked for.
    pub fn unchanged(project: Project) -> Self {
        Self {
            project,
            changed: Vec::new(),
            skipped: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Skipped {
    pub instance: String,

    pub reason: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ListQuery {
    // Labels a listed project carries, as `KEY=VALUE[,KEY=VALUE]`.
    pub selector: Option<String>,
}

named_enum! {
    // Who else sees an image name of a project.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Share {
        #[default]
        Private = "private",
        // Every project below the owner.
        Subtree = "subtree",
        // Every project; sharing with the cluster takes a write on it.
        Cluster = "cluster",
    }
}

#[cfg(feature = "sql")]
capsid_core::sql_text!(Share);

// A project and the projects above it, top first: what finds the image names
// its ancestors share with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lineage(Vec<ProjectId>);

impl Lineage {
    // `path` runs from the top down to the project, which comes last.
    pub fn create(path: Vec<ProjectId>) -> Result<Self> {
        if path.is_empty() {
            return Err(Error::invalid("a lineage names its project"));
        }
        Ok(Self(path))
    }

    // A project at the top, with nothing above it.
    pub fn top(project: ProjectId) -> Self {
        Self(vec![project])
    }

    pub fn project(&self) -> ProjectId {
        self.0[self.0.len() - 1]
    }

    // The projects above, nearest first.
    pub fn ancestors(&self) -> impl Iterator<Item = ProjectId> + '_ {
        self.0[..self.0.len() - 1].iter().rev().copied()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ProjectCreateRequest"))]
pub struct CreateRequest {
    pub request_id: RequestId,

    // The new project's path from the caller's own project, such as
    // `x/acme`; its last name is the new project's, and the rest names the
    // parent.
    pub path: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,

    // A profile of the parent; at the top, `default` when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,

    #[serde(default)]
    pub labels: Labels,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct UpdateRequest {
    // `Some(None)` leaves a project below the top without a profile of its
    // own.
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub profile: Option<Option<String>>,

    // `Some(None)` clears it.
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub kind: Option<Option<String>>,

    // Domains to give or, with `false`, to take away with their routes.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub domains: BTreeMap<String, bool>,

    // Labels to set; `None` removes one.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, Option<String>>,
}

// A field that is present, even as `null`, is a change; serde would otherwise
// read `null` as an absent field and drop the clear.
#[expect(
    clippy::option_option,
    reason = "the patch fields it deserializes tell an absent field from an explicit null"
)]
pub(crate) fn present<'de, T, D>(deserializer: D) -> result::Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

impl UpdateRequest {
    pub fn apply(&self, project: &mut Project) -> Result<()> {
        if let Some(profile) = &self.profile {
            project.profile.clone_from(profile);
        }

        if let Some(kind) = &self.kind {
            if let Some(kind) = kind {
                PROJECT_KIND.validate(kind)?;
            }

            project.kind.clone_from(kind);
        }

        for (domain, given) in &self.domains {
            if *given {
                edge::validate_host(domain)?;
                project.domains.insert(domain.clone());
            } else {
                project.domains.remove(domain);
            }
        }

        if project.domains.len() > MAX_DOMAINS {
            return Err(Error::invalid(format!(
                "a project has at most {MAX_DOMAINS} domains"
            )));
        }

        if !self.labels.is_empty() {
            let mut labels: BTreeMap<String, String> = project.labels.clone().into();
            for (key, value) in &self.labels {
                match value {
                    Some(value) => labels.insert(key.clone(), value.clone()),
                    None => labels.remove(key),
                };
            }

            project.labels = Labels::try_from(labels)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub project: Project,

    pub terms: Terms,

    pub usage: Usage,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_project_names_are_dns_labels() {
        assert!(PROJECT_NAME.validate("team-a").is_ok());
        assert!(PROJECT_NAME.validate("Team").is_err());
        assert!(PROJECT_NAME.validate("a_b").is_err());
        assert!(PROJECT_NAME.validate("-a").is_err());
    }

    fn project(name: &str) -> Project {
        Project {
            id: ProjectId::new(),
            name: name.to_owned(),
            path: name.to_owned(),
            parent: None,
            kind: None,
            profile: Some(profile::DEFAULT.to_owned()),
            restriction: Restriction::default(),
            domains: BTreeSet::new(),
            labels: Labels::default(),
            suspension: None,
            removal: None,
            script_host: HostSettings::default(),
            created_by: None,
            created_at: UnixMillis::from_ms(1),
        }
    }

    #[test]
    fn test_paths_have_at_most_the_maximum_depth_of_valid_names() {
        assert_eq!(path_names("x/acme").ok(), Some(vec!["x", "acme"]));
        assert!(path_names("x//acme").is_err());
        assert!(path_names("x/Acme").is_err());
        assert!(path_names("a/b/c/d/e/f").is_err());
    }

    #[test]
    fn test_label_updates_set_and_remove_keys() -> Result {
        let mut team = project("team");
        let update = UpdateRequest {
            labels: BTreeMap::from([
                ("customer".into(), Some("acme".into())),
                ("plan".into(), Some("free".into())),
            ]),
            ..UpdateRequest::default()
        };
        update.apply(&mut team)?;
        let update = UpdateRequest {
            labels: BTreeMap::from([("plan".into(), None)]),
            ..UpdateRequest::default()
        };
        update.apply(&mut team)?;
        assert_eq!(team.labels, "customer=acme".parse()?);
        assert!(team.labels.contains(&"customer=acme".parse()?));
        assert!(!team.labels.contains(&"customer=other".parse()?));
        Ok(())
    }
}
