use std::collections::BTreeSet;

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    ChildBudget, DesiredState, Egress, EgressPolicy, Instance, InstanceId, Name, ObservedState,
    ProjectId, RequestId, ScriptId, Valid, Validate, WorkloadId, bucket, bundle, event,
    ledger::{self, Access},
    placement::Rules,
    script::{self, ScriptState},
    time::UnixMillis,
    workload::{Lifecycle, Spec, Template, Workload},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, egress,
        workloads::{self, Owner, deploy, find_revision, get_owner},
    },
    receipts::{self, RequestKind},
};

const LIST_CHILDREN: &str = "
    SELECT c.name, w.record FROM guest_children c
    JOIN workload_records w ON w.id = c.workload
    WHERE c.parent = ?1
    ORDER BY c.name";

// A child's parent is an instance, or a script whose sandboxes they are.
const LIST_ACTIVE_CHILDREN: &str = "
    SELECT c.workload, i.record, s.state FROM guest_children c
    JOIN workloads w ON w.id = c.workload
    LEFT JOIN instances i ON i.id = c.parent
    LEFT JOIN scripts s ON s.id = c.parent
    WHERE w.state = 'active'";

const PARENT_BY_WORKLOAD: &str = "SELECT parent FROM guest_children WHERE workload = ?1";

const CHILD_BY_NAME: &str = "
    SELECT c.workload FROM guest_children c JOIN workloads w ON w.id = c.workload
    WHERE c.parent = ?1 AND c.name = ?2 AND w.state <> 'removed'";

const INSERT_CHILD: &str = "
    INSERT INTO guest_children (workload, parent, name) VALUES (?1, ?2, ?3)
    ON CONFLICT(workload) DO NOTHING";

// How deep a tree of children goes.
const MAX_DEPTH: usize = 4;

pub struct Child {
    pub name: Name,

    pub workload: Workload,
}

// What starts children and bounds them: a sandbox with a children budget, or
// a script with a sandboxes budget, which the script host that runs it acts
// for.
#[derive(Clone, Copy)]
pub enum Parent<'a> {
    Instance(&'a Instance),

    Script {
        host: &'a Instance,

        script: ScriptId,

        spec: &'a script::Spec,
    },
}

impl Parent<'_> {
    // The parent's ID in `guest_children`.
    fn key(&self) -> String {
        match self {
            Self::Instance(instance) => instance.id.to_string(),
            Self::Script { script, .. } => script.to_string(),
        }
    }

    fn project(&self) -> ProjectId {
        match self {
            Self::Instance(instance) => instance.project,
            Self::Script { host, .. } => host.project,
        }
    }

    fn budget(&self) -> Result<&ChildBudget> {
        let budget = match self {
            Self::Instance(instance) => instance.spec.children.as_ref(),
            Self::Script { spec, .. } => spec.sandboxes.as_ref(),
        };
        budget.ok_or_else(|| match self {
            Self::Instance(_) => StoreError::denied("this sandbox declares no children budget"),
            Self::Script { .. } => StoreError::denied("this script declares no sandboxes budget"),
        })
    }

    fn events(&self) -> &BTreeSet<event::Kind> {
        match self {
            Self::Instance(instance) => &instance.spec.events,
            Self::Script { spec, .. } => &spec.events,
        }
    }

    // A script's sandboxes reach no further than the host that runs it.
    fn egress(&self) -> &EgressPolicy {
        match self {
            Self::Instance(instance) | Self::Script { host: instance, .. } => &instance.spec.egress,
        }
    }

    // How the parent may use the bucket it binds as `name`; a script binds
    // its buckets to write.
    fn bucket_access(&self, name: &str) -> Option<bucket::Access> {
        match self {
            Self::Instance(instance) => instance
                .spec
                .buckets
                .iter()
                .find(|own| own.name.as_str() == name)
                .map(|own| own.access),
            Self::Script { spec, .. } => spec
                .buckets
                .values()
                .any(|bucket| bucket.as_str() == name)
                .then_some(bucket::Access::Write),
        }
    }

    fn bundles(&self) -> &[bundle::Mount] {
        match self {
            Self::Instance(instance) => &instance.spec.bundles,
            Self::Script { .. } => &[],
        }
    }

    fn ledgers(&self) -> &[ledger::Binding] {
        match self {
            Self::Instance(instance) => &instance.spec.ledgers,
            Self::Script { .. } => &[],
        }
    }

    fn functions_allow(&self, child: &Spec) -> bool {
        match self {
            Self::Instance(instance) => child
                .template
                .launch
                .functions
                .is_subset(&instance.spec.functions),
            Self::Script { spec, .. } => child
                .template
                .launch
                .functions
                .iter()
                .all(|function| spec.functions.values().any(|own| own == function)),
        }
    }
}

// A child's definition after its parent's checks, on the parent's runtime and
// placement, so its image resolves against what will run.
pub struct ChildDefinition {
    name: Name,

    spec: Valid<Spec>,
}

impl ChildDefinition {
    pub fn create(store: &mut ControllerStore, parent: Parent<'_>, mut spec: Spec) -> Result<Self> {
        let name = spec.template.name.clone();
        check_definition(parent, &spec)?;
        check_egress(&store.connection, parent, &spec.template.launch.egress)?;
        let launch = &mut spec.template.launch;
        store.resolve_egress(&mut launch.egress, Some(&mut launch.environment))?;
        // A sandbox's children follow it: onto its runtime, no higher than
        // its priority, and onto workers that carry its labels. A script's
        // sandboxes take what they ask for within the project's terms.
        if let Parent::Instance(parent) = parent {
            spec.template.launch.runtime = parent.spec.runtime;
            spec.template.launch.priority = spec.template.launch.priority.min(parent.spec.priority);
            spec.template.launch.preemptible |= parent.spec.preemptible;
            spec.template.launch.placement = Rules {
                labels: parent.spec.placement.labels.clone(),
                tolerate: parent.spec.placement.tolerate.clone(),
                ..Rules::default()
            };
        }

        spec.template.name = workload_name(&parent.key(), &name)?;
        Ok(Self {
            name,
            spec: Valid::create(spec)?,
        })
    }
}

struct Charge {
    vcpus: u32,

    memory_mib: u32,
}

fn workload_name(parent: &str, name: &Name) -> Result<Name> {
    Ok(Name::create(format!("{name}-{}", &parent[..8]))?)
}

fn current(connection: &Connection, parent: &str) -> Result<Vec<Child>> {
    let rows = records::rows(connection, LIST_CHILDREN, [parent], |row| {
        Ok((row.get::<_, Name>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut children = Vec::new();
    for (name, record) in rows {
        let workload: Workload = records::decode(&record)?;
        if workload.state != Lifecycle::Removed {
            children.push(Child { name, workload });
        }
    }
    Ok(children)
}

fn charge(template: &Template, replicas: u16) -> Charge {
    let replicas = u32::from(replicas);
    let (own_cpu, own_memory) = template
        .launch
        .children
        .as_ref()
        .map_or((0, 0), |own| (u32::from(own.vcpus), own.memory_mib));
    Charge {
        vcpus: (u32::from(template.launch.resources.vcpus) + own_cpu) * replicas,
        memory_mib: template
            .launch
            .resources
            .memory_mib
            .saturating_add(own_memory)
            .saturating_mul(replicas),
    }
}

fn depth(connection: &Connection, mut instance: InstanceId) -> Result<usize> {
    let mut depth = 0;
    while let Some(workload) = get_owner(connection, instance)? {
        let Some(parent) =
            records::value::<InstanceId>(connection, PARENT_BY_WORKLOAD, [workload.id])?
        else {
            break;
        };
        instance = parent;
        depth += 1;
        if depth > MAX_DEPTH {
            break;
        }
    }
    Ok(depth)
}

// A child reaches no more than its parent does now. One that follows the same
// policy may, since who may change that decides for both.
fn check_egress(connection: &Connection, parent: Parent<'_>, asked: &Egress) -> Result<()> {
    if *asked == Egress::None || *asked == (*parent.egress()).into() {
        return Ok(());
    }

    let own = egress::policy_of(connection, *parent.egress())?;
    let asked = egress::asked(connection, parent.project(), asked)?;
    if *parent.egress() == EgressPolicy::None || !own.covers(&asked) {
        return Err(StoreError::denied(
            "a child cannot reach further than its parent",
        ));
    }
    Ok(())
}

fn check_definition(parent: Parent<'_>, spec: &Spec) -> Result<()> {
    let budget = parent.budget()?;
    if !budget.images.contains(&spec.template.launch.image) {
        return Err(StoreError::denied(
            "the children budget does not allow this image",
        ));
    }

    if !spec.template.launch.published_ports.is_empty()
        || !spec.template.launch.mounts.is_empty()
        || !spec.template.launch.workspaces.is_empty()
        || spec.template.launch.private_network.is_some()
        || !spec.template.launch.secrets.is_empty()
        || spec.autoscale.is_some()
        || spec.template.launch.placement != Rules::default()
    {
        return Err(StoreError::denied(
            "children cannot publish ports, mount storage, join private networks, receive secrets, autoscale, or choose placement",
        ));
    }

    // A parent's budget counts no GPUs, so its children could take every one.
    if spec.template.launch.resources.gpu.is_some() {
        return Err(StoreError::denied("children cannot have GPUs"));
    }

    // A child reads no event kind its parent cannot.
    if !spec.template.launch.events.is_subset(parent.events()) {
        return Err(StoreError::denied(
            "a child can read only event kinds its parent reads",
        ));
    }

    // A child may mount only bundles its parent has, such as the code it runs.
    if !spec.template.launch.bundles.iter().all(|mount| {
        parent
            .bundles()
            .iter()
            .any(|own| own.bundle == mount.bundle)
    }) {
        return Err(StoreError::denied(
            "a child can mount only its parent's bundles",
        ));
    }

    if let Some(own) = &spec.template.launch.children {
        own.validate()?;
        if !own.images.iter().all(|image| budget.images.contains(image)) {
            return Err(StoreError::denied(
                "a child's children budget may name only its parent's images",
            ));
        }
    }

    if !parent.functions_allow(spec) {
        return Err(StoreError::denied(
            "a child can call only its parent's functions",
        ));
    }

    for binding in &spec.template.launch.buckets {
        let granted = parent
            .bucket_access(binding.name.as_str())
            .ok_or_else(|| StoreError::denied("a child can bind only its parent's buckets"))?;
        if binding.access == bucket::Access::Write && granted != bucket::Access::Write {
            return Err(StoreError::denied(
                "a child cannot write a bucket its parent only reads",
            ));
        }
    }

    for binding in &spec.template.launch.ledgers {
        let granted = parent
            .ledgers()
            .iter()
            .find(|own| own.name == binding.name)
            .ok_or_else(|| StoreError::denied("a child can bind only its parent's ledgers"))?;
        if binding.access == Access::Append && granted.access != Access::Append {
            return Err(StoreError::denied(
                "a child cannot write a ledger its parent only reads",
            ));
        }
    }
    Ok(())
}

impl ControllerStore {
    pub fn spawn_child(
        &mut self,
        parent: Parent<'_>,
        request_id: RequestId,
        child: ChildDefinition,
        now: UnixMillis,
    ) -> Result<Child> {
        let ChildDefinition { name, spec } = child;
        let by = self.requester();
        let tx = self.connection.write()?;
        if !receipts::exists(&tx, self.scope, RequestKind::Workload, request_id)? {
            let budget = parent.budget()?;
            let depth = match parent {
                Parent::Instance(instance) => depth(&tx, instance.id)?,
                Parent::Script { .. } => 0,
            };
            if depth >= MAX_DEPTH {
                return Err(StoreError::denied(
                    "this tree of children is already four levels deep",
                ));
            }

            let children = current(&tx, &parent.key())?;
            if children.iter().any(|child| child.name == name) {
                return Err(StoreError::conflict(format!("child {name} exists already")));
            }

            if children.len() >= usize::from(budget.max) {
                return Err(StoreError::quota_exceeded(
                    "the children budget allows no more children",
                ));
            }

            let mut total = charge(&spec.template, spec.replicas);
            for child in &children {
                let existing = find_revision(&tx, child.workload.revision)?.spec;
                let charged = charge(&existing, child.workload.desired_replicas);
                total.vcpus += charged.vcpus;
                total.memory_mib = total.memory_mib.saturating_add(charged.memory_mib);
            }
            if total.vcpus > u32::from(budget.vcpus) || total.memory_mib > budget.memory_mib {
                return Err(StoreError::quota_exceeded(
                    "the children budget has no CPU or memory left for this child",
                ));
            }
        }

        let workload = deploy(
            &tx,
            &by,
            parent.project(),
            request_id,
            spec,
            Owner::Project,
            now,
        )?;
        records::execute(&tx, INSERT_CHILD, params![workload.id, parent.key(), name])?;
        tx.commit()?;
        Ok(Child { name, workload })
    }

    pub fn list_children(&self, parent: Parent<'_>) -> Result<Vec<Child>> {
        current(&self.connection, &parent.key())
    }

    pub fn find_child(&self, parent: Parent<'_>, name: &str) -> Result<Workload> {
        let tx = self.connection.snapshot()?;
        let id = records::value::<WorkloadId>(&tx, CHILD_BY_NAME, params![parent.key(), name])?
            .ok_or_else(|| StoreError::missing(Resource::Workload, name))?;
        workloads::find(&tx, id)
    }

    pub fn list_orphaned_children(&self) -> Result<Vec<WorkloadId>> {
        let rows = records::rows(&self.connection, LIST_ACTIVE_CHILDREN, [], |row| {
            Ok((
                row.get::<_, WorkloadId>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?;
        let mut orphaned = BTreeSet::new();
        for (workload, parent, script) in rows {
            let ended = match (parent, script) {
                (None, Some(state)) => state == ScriptState::Removed.as_str(),
                (None, None) => true,
                (Some(record), _) => {
                    let parent: Instance = records::decode(&record)?;
                    parent.desired != DesiredState::Running
                        || parent.observed.ended()
                        || parent.observed == ObservedState::Removed
                }
            };
            if ended {
                orphaned.insert(workload);
            }
        }
        Ok(orphaned.into_iter().collect())
    }
}

#[cfg(test)]
mod tests;
