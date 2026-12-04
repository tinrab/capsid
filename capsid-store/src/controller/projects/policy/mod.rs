use capsid_model::{
    EgressPolicy, InstanceSpec, Isolation, Launch, NodeId, ProjectId, PublishedPort, Runtime,
    project::{Project, RuntimeChoice},
};
use rusqlite::Connection;

use crate::controller::projects::find;
use capsid_database::StoreError;
use capsid_placement::{Candidate, labels_match};

// The parts of a spec that a project's policy constrains.
pub(crate) struct Shape<'a> {
    runtime: Runtime,
    isolation: Isolation,
    gpus: u8,
    ports: &'a [PublishedPort],
    egress: &'a EgressPolicy,
}

impl<'a> From<&'a InstanceSpec> for Shape<'a> {
    fn from(spec: &'a InstanceSpec) -> Self {
        Self {
            runtime: spec.runtime,
            isolation: spec.isolation,
            gpus: spec.resources.gpus,
            ports: &spec.published_ports,
            egress: &spec.egress,
        }
    }
}

impl<'a> From<&'a Launch> for Shape<'a> {
    fn from(launch: &'a Launch) -> Self {
        Self {
            runtime: launch.runtime,
            isolation: launch.isolation,
            gpus: launch.resources.gpus,
            ports: &launch.published_ports,
            egress: &launch.egress,
        }
    }
}

fn refuse(project: &Project, what: &str, change: &str) -> StoreError {
    StoreError::denied(format!(
        "project {} {what}; a cluster admin can change this with `capsid project set {} {change}`",
        project.name, project.name
    ))
}

pub(crate) fn check<'a>(
    connection: &Connection,
    project: ProjectId,
    shape: impl Into<Shape<'a>>,
) -> Result<(), StoreError> {
    let project = find(connection, project)?;
    allows(&project, &shape.into())
}

fn allows(project: &Project, shape: &Shape<'_>) -> Result<(), StoreError> {
    let policy = &project.policy;
    let choice = RuntimeChoice {
        runtime: shape.runtime,
        isolation: shape.isolation,
    };
    if !policy.runtimes.contains(&choice) {
        let mut allowed: Vec<String> = policy.runtimes.iter().map(ToString::to_string).collect();
        allowed.push(choice.to_string());
        return Err(refuse(
            project,
            &format!("does not allow the {choice} runtime"),
            &format!("--runtimes {}", allowed.join(",")),
        ));
    }

    if shape.gpus > 0 && !policy.gpus {
        return Err(refuse(
            project,
            "does not allow GPUs",
            "--gpus-allowed true",
        ));
    }

    for port in shape.ports {
        let host = port.host_port.get();
        match policy.host_ports {
            None => {
                return Err(refuse(
                    project,
                    "does not allow published host ports",
                    "--host-ports 20000-20999",
                ));
            }
            Some(range) if !range.range().contains(&host) => {
                return Err(refuse(
                    project,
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
                project,
                &format!(
                    "publishes ports on loopback only, not {}",
                    port.bind_address
                ),
                "--public-bind true",
            ));
        }
    }

    if !policy.egress.allows(shape.egress) {
        let (kind, mode) = match shape.egress {
            EgressPolicy::Public => ("public", "public"),
            _ => ("policy", "policies"),
        };
        return Err(refuse(
            project,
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
) -> Result<Vec<&'c Candidate>, StoreError> {
    let project = find(connection, project)?;
    let required = &project.policy.placement;
    let allowed: Vec<&Candidate> = candidates
        .iter()
        .filter(|candidate| required.is_empty() || labels_match(required, &candidate.report))
        .collect();
    if let Some(node) = target
        && candidates.iter().any(|candidate| candidate.node == node)
        && !allowed.iter().any(|candidate| candidate.node == node)
    {
        return Err(refuse(
            &project,
            &format!("runs only on workers with its placement labels, which {node} lacks"),
            "--clear-placement",
        ));
    }
    Ok(allowed)
}

// The controller's own host carries no labels, so a project with placement
// labels never runs there.
pub(crate) fn admits_local(connection: &Connection, project: ProjectId) -> Result<(), StoreError> {
    let project = find(connection, project)?;
    if project.policy.placement.is_empty() {
        return Ok(());
    }
    Err(refuse(
        &project,
        "runs only on workers with its placement labels",
        "--clear-placement",
    ))
}

#[cfg(test)]
mod tests;
