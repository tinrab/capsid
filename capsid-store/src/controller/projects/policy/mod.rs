use capsid_database::{Result, StoreError};
use capsid_model::{
    EgressPolicy, InstanceSpec, Isolation, Launch, NodeId, ProjectId, PublishedPort, Resources,
    Runtime,
    cluster::Labels,
    placement::Priority,
    profile::{self, Ceiling, Terms},
    project::RuntimeChoice,
    workload::{Placement, Template},
};
use capsid_placement::{Candidate, labels_match};
use rusqlite::Connection;

use crate::controller::projects::{terms, terms_for};

// The parts of a spec that a project's policy and ceilings constrain.
pub(crate) struct Shape<'a> {
    runtime: Runtime,
    isolation: Isolation,
    resources: &'a Resources,
    ports: &'a [PublishedPort],
    egress: &'a EgressPolicy,
    priority: Priority,
    tolerate: Option<&'a Labels>,
}

impl<'a> From<&'a InstanceSpec> for Shape<'a> {
    fn from(spec: &'a InstanceSpec) -> Self {
        Self {
            runtime: spec.runtime,
            isolation: spec.isolation,
            resources: &spec.resources,
            ports: &spec.published_ports,
            egress: &spec.egress,
            priority: spec.priority,
            tolerate: Some(&spec.placement.tolerate),
        }
    }
}

impl<'a> From<&'a Launch> for Shape<'a> {
    fn from(launch: &'a Launch) -> Self {
        Self {
            runtime: launch.runtime,
            isolation: launch.isolation,
            resources: &launch.resources,
            ports: &launch.published_ports,
            egress: &launch.egress,
            priority: launch.priority,
            tolerate: None,
        }
    }
}

impl<'a> From<&'a Template> for Shape<'a> {
    fn from(template: &'a Template) -> Self {
        let tolerate = match &template.placement {
            Placement::Cluster(rules) => Some(&rules.tolerate),
            Placement::Local => None,
        };
        Self {
            tolerate,
            ..Shape::from(&template.launch)
        }
    }
}

// The policy is the narrowest of every level's profile. With one profile on
// the path the refusal names it; otherwise each must allow the change.
fn refuse(terms: &Terms, what: &str, change: &str) -> StoreError {
    let profiles: Vec<_> = terms
        .levels
        .iter()
        .filter_map(|level| Some((level.path.as_ref(), level.profile.as_ref()?)))
        .collect();
    if let [(Some(_), profile)] = profiles.as_slice() {
        let profile = &profile.name;
        // The built-in profile cannot change, so the only way is another one.
        if profile == profile::UNRESTRICTED {
            return StoreError::denied(format!(
                "project {}'s profile {profile} {what}; the provider can make a profile that allows it, as `capsid profile set NAME {change}` does, and give it to the project with `capsid project set {} --profile NAME`",
                terms.project, terms.project
            ));
        }

        return StoreError::denied(format!(
            "project {}'s profile {profile} {what}; the provider can change this with `capsid profile set {profile} {change}` or give the project another profile",
            terms.project
        ));
    }

    StoreError::denied(format!(
        "the policy of project {} {what}; every profile on its path must allow it, as `capsid profile set PROFILE {change}` does",
        terms.project
    ))
}

// Refuses a shape the project's terms do not allow; `home` is the caller's
// own project, which decides what refusals name.
pub(crate) fn check<'a>(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    shape: impl Into<Shape<'a>>,
) -> Result<()> {
    allows(&terms_for(connection, project, home)?, &shape.into())
}

fn allows(terms: &Terms, shape: &Shape<'_>) -> Result<()> {
    let resources = shape.resources;
    for (ceiling, value) in [
        (Ceiling::InstanceVcpus, u64::from(resources.vcpus)),
        (Ceiling::InstanceMemoryMib, u64::from(resources.memory_mib)),
        (
            Ceiling::InstanceWritableMib,
            u64::from(resources.writable_mib),
        ),
        (Ceiling::InstanceGpus, u64::from(resources.gpus)),
        (Ceiling::InstancePriority, u64::from(shape.priority.get())),
    ] {
        terms.check(ceiling, value)?;
    }

    let policy = terms.policy();
    let choice = RuntimeChoice {
        runtime: shape.runtime,
        isolation: shape.isolation,
    };
    if !policy.runtimes.contains(&choice) {
        let mut allowed: Vec<String> = policy.runtimes.iter().map(ToString::to_string).collect();
        allowed.push(choice.to_string());
        return Err(refuse(
            terms,
            &format!("does not allow the {choice} runtime"),
            &format!("--runtimes {}", allowed.join(",")),
        ));
    }

    if resources.gpus > 0 && !policy.gpus {
        return Err(refuse(terms, "does not allow GPUs", "--gpus-allowed true"));
    }

    for port in shape.ports {
        let host = port.host_port.get();
        match policy.host_ports {
            None => {
                return Err(refuse(
                    terms,
                    "does not allow published host ports",
                    "--host-ports 20000-20999",
                ));
            }
            Some(range) if !range.range().contains(&host) => {
                return Err(refuse(
                    terms,
                    &format!(
                        "allows host ports {}-{}, not {host}",
                        range.first, range.last
                    ),
                    &format!(
                        "--host-ports {}-{}",
                        range.first.min(host),
                        range.last.max(host)
                    ),
                ));
            }
            Some(_) => {}
        }

        if !policy.public_bind && !port.bind_address.is_loopback() {
            return Err(refuse(
                terms,
                &format!(
                    "publishes ports on loopback only, not {}",
                    port.bind_address
                ),
                "--public-bind true",
            ));
        }
    }

    if let Some(tolerate) = shape.tolerate
        && !policy.tolerations.allows(tolerate)
    {
        return Err(refuse(
            terms,
            &format!("does not allow tolerating the taints {tolerate}"),
            &format!("--tolerations {tolerate}"),
        ));
    }

    if !policy.egress.allows(shape.egress) {
        let (kind, mode) = match shape.egress {
            EgressPolicy::Public => ("public", "public"),
            _ => ("policy", "policies"),
        };
        return Err(refuse(
            terms,
            &format!("does not allow {kind} egress"),
            &format!("--egress {mode}"),
        ));
    }
    Ok(())
}

// The candidates that carry the project's placement labels. A worker named
// outright must carry them too.
pub(crate) fn placement<'c>(
    connection: &Connection,
    project: ProjectId,
    candidates: &'c [Candidate],
    target: Option<NodeId>,
) -> Result<Vec<&'c Candidate>> {
    let terms = terms(connection, project)?;
    let required = &terms.policy().placement;
    let allowed: Vec<&Candidate> = candidates
        .iter()
        .filter(|candidate| required.is_empty() || labels_match(required, &candidate.report))
        .collect();
    if let Some(node) = target
        && candidates.iter().any(|candidate| candidate.node == node)
        && !allowed.iter().any(|candidate| candidate.node == node)
    {
        return Err(refuse(
            &terms,
            &format!("runs only on workers with its placement labels, which {node} lacks"),
            "--clear-placement",
        ));
    }
    Ok(allowed)
}

// The taints every instance of the project tolerates.
pub(crate) fn tolerations(connection: &Connection, project: ProjectId) -> Result<Labels> {
    Ok(terms(connection, project)?.policy().tolerations.granted())
}

// The controller's own host carries no labels, so a project with placement
// labels never runs there.
pub(crate) fn admits_local(connection: &Connection, project: ProjectId) -> Result<()> {
    let terms = terms(connection, project)?;
    if terms.policy().placement.is_empty() {
        return Ok(());
    }
    Err(refuse(
        &terms,
        "runs only on workers with its placement labels",
        "--clear-placement",
    ))
}

#[cfg(test)]
mod tests;
