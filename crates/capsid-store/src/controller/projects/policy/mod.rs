use std::collections::BTreeSet;

use capsid_database::{Result, StoreError};
use capsid_model::{
    EgressPolicy, InstanceId, InstanceSpec, Launch, NodeId, ProjectId, PublishedPort, Resources,
    Runtime,
    cluster::Labels,
    gpu::Kinds,
    placement::Priority,
    profile::{self, Ceiling, Terms},
    project::EgressMode,
    standby::Standby,
    workload::Template,
};
use capsid_placement::Candidate;
use rusqlite::Connection;

use crate::controller::{
    egress,
    projects::{quota, terms, terms_for, usage},
};

// The parts of a spec that a project's policy and ceilings constrain.
pub(crate) struct Shape<'a> {
    runtime: Runtime,

    resources: &'a Resources,

    ports: &'a [PublishedPort],

    egress: EgressPolicy,

    priority: Priority,

    tolerate: Option<&'a Labels>,

    standby: Standby,

    // Zero before the image is known.
    image_mib: u64,
}

impl<'a> From<&'a InstanceSpec> for Shape<'a> {
    fn from(spec: &'a InstanceSpec) -> Self {
        Self {
            runtime: spec.runtime,
            resources: &spec.resources,
            ports: &spec.published_ports,
            egress: spec.egress,
            priority: spec.priority,
            tolerate: Some(&spec.placement.tolerate),
            standby: spec.standby,
            image_mib: spec.image_mib,
        }
    }
}

impl<'a> TryFrom<&'a Launch> for Shape<'a> {
    type Error = StoreError;

    fn try_from(launch: &'a Launch) -> Result<Self> {
        Ok(Self {
            runtime: launch.runtime,
            resources: &launch.resources,
            ports: &launch.published_ports,
            egress: launch.egress.policy()?,
            priority: launch.priority,
            tolerate: Some(&launch.placement.tolerate),
            standby: Standby::None,
            image_mib: 0,
        })
    }
}

impl<'a> TryFrom<&'a Template> for Shape<'a> {
    type Error = StoreError;

    fn try_from(template: &'a Template) -> Result<Self> {
        Ok(Self {
            standby: template.standby(),
            ..Self::try_from(&template.launch)?
        })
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
        if *profile == profile::UNRESTRICTED {
            return StoreError::denied(format!(
                "project {}'s profile {profile} {what}; the provider can make a profile that allows it, as `capsid profile put NAME {change}` does, and give it to the project with `capsid project set {} --profile NAME`",
                terms.project, terms.project
            ));
        }

        return StoreError::denied(format!(
            "project {}'s profile {profile} {what}; the provider can change this with `capsid profile put {profile} {change}` or give the project another profile",
            terms.project
        ));
    }

    StoreError::denied(format!(
        "the policy of project {} {what}; every profile on its path must allow it, as `capsid profile put PROFILE {change}` does",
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
    let terms = terms_for(connection, project, home)?;
    let shape = shape.into();
    allows(&terms, &shape)?;
    allows_egress(connection, &terms, shape.egress)
}

pub(crate) fn check_egress(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    egress: EgressPolicy,
) -> Result<()> {
    allows_egress(connection, &terms_for(connection, project, home)?, egress)
}

fn allows_egress(connection: &Connection, terms: &Terms, egress: EgressPolicy) -> Result<()> {
    let mode = terms.policy().egress;
    if !mode.allows(&egress) {
        let (kind, mode) = match egress {
            EgressPolicy::Follows(followed) if !followed.public => ("policy", "policies"),
            _ => ("public", "public"),
        };
        return Err(refuse(
            terms,
            &format!("does not allow {kind} egress"),
            &format!("--egress {mode}"),
        ));
    }

    if mode != EgressMode::Public && egress::reaches_any_host(connection, egress)? {
        return Err(refuse(
            terms,
            "does not allow egress to any host",
            "--egress public",
        ));
    }
    Ok(())
}

fn allows(terms: &Terms, shape: &Shape<'_>) -> Result<()> {
    let resources = shape.resources;
    for (ceiling, value) in [
        (Ceiling::ImageMib, shape.image_mib),
        (Ceiling::InstanceVcpus, u64::from(resources.vcpus)),
        (Ceiling::InstanceMemoryMib, u64::from(resources.memory_mib)),
        (
            Ceiling::InstanceWritableMib,
            u64::from(resources.writable_mib),
        ),
        (Ceiling::InstanceGpus, u64::from(resources.gpu_count())),
        (Ceiling::InstancePriority, u64::from(shape.priority.get())),
    ] {
        terms.check(ceiling, value)?;
    }

    let policy = terms.policy();
    let runtime = shape.runtime;
    if !policy.runtimes.contains(&runtime) {
        let mut allowed: Vec<String> = policy.runtimes.iter().map(ToString::to_string).collect();
        allowed.push(runtime.to_string());
        return Err(refuse(
            terms,
            &format!("does not allow the {runtime} runtime"),
            &format!("--runtimes {}", allowed.join(",")),
        ));
    }

    if let Some(request) = &resources.gpu {
        if policy.gpu_kinds == Kinds::NONE {
            return Err(refuse(terms, "does not allow GPUs", "--gpu-kinds all"));
        }

        if let Some(kind) = request
            .kinds
            .iter()
            .find(|kind| !policy.gpu_kinds.contains(kind))
        {
            return Err(refuse(
                terms,
                &format!("allows the GPU kinds {}, not {kind}", policy.gpu_kinds),
                &format!("--gpu-kinds {kind}"),
            ));
        }

        if !policy.gpu_runtimes.contains(&runtime) {
            return Err(refuse(
                terms,
                &format!("does not allow GPUs in the {runtime} runtime"),
                &format!("--gpu-runtimes {runtime}"),
            ));
        }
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

    if shape.standby > policy.standby {
        return Err(refuse(
            terms,
            &format!(
                "allows the standby {}, not {}",
                policy.standby, shape.standby
            ),
            &format!("--standby {}", shape.standby),
        ));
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
    Ok(())
}

pub(crate) fn network_mib(connection: &Connection, project: ProjectId) -> Result<u32> {
    Ok(terms(connection, project)?.policy().network_mib)
}

// The most standby that a project allows.
pub(crate) fn standby(connection: &Connection, project: ProjectId) -> Result<Standby> {
    Ok(terms(connection, project)?.policy().standby)
}

// The shortest time between the saves that a project allows its sandboxes.
pub(crate) fn standby_every_ms(connection: &Connection, project: ProjectId) -> Result<u64> {
    Ok(terms(connection, project)?.policy().standby_every_ms)
}

// The kinds of GPU that a project may use now: those its policy allows, without
// the ones it has as many of as it may. `restarting` gives its own back first.
pub(crate) fn gpu_kinds(
    connection: &Connection,
    project: ProjectId,
    resources: &Resources,
    restarting: Option<InstanceId>,
) -> Result<Kinds> {
    let Some(request) = &resources.gpu else {
        return Ok(Kinds::ALL);
    };
    let terms = terms(connection, project)?;
    let mut full = BTreeSet::new();
    let mut reason = None;
    for (kind, spent) in quota::spent_kinds(connection, &terms)? {
        // Other kinds that the request names may still do.
        if request.kinds.is_empty() || request.kinds.contains(&kind) {
            reason = Some(spent);
        }

        full.insert(kind);
    }

    for (level, at) in terms.levels.iter().enumerate() {
        let limits = terms.level_gpu_kinds(level);
        if limits.is_empty() {
            continue;
        }

        let used = usage::gpus_by_kind(connection, at.project, restarting)?;
        for (kind, bound) in limits {
            let used = used.get(kind).copied().unwrap_or_default();
            if used + u64::from(request.count) > bound.value {
                reason = Some(terms.describe_gpu_kind(level, kind, used, bound.value));
                full.insert(kind.clone());
            }
        }
    }

    let allowed = terms.policy().gpu_kinds.narrow(&Kinds::Except(full));
    let possible = match (&allowed, request.kinds.as_slice()) {
        (Kinds::Only(kinds), []) => !kinds.is_empty(),
        (Kinds::Except(_), []) => true,
        (allowed, kinds) => kinds.iter().any(|kind| allowed.contains(kind)),
    };
    match reason {
        Some(reason) if !possible => Err(StoreError::quota_exceeded(reason)),
        _ => Ok(allowed),
    }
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
        .filter(|candidate| candidate.marks.labels.contains(required))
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

#[cfg(test)]
mod tests;
