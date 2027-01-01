use std::collections::BTreeSet;

use capsid_cluster_registry::placement::restore_candidates;
use capsid_controller::Context;
use capsid_core::{Category, range};
use capsid_error::{Error, Result};
use capsid_model::{
    DesiredState, InstanceSpec, Name, ObservedState, OperationState, Valid,
    checkpoint::{self, Checkpoint},
    fork::{Fork, ForkRequest, State},
    ledger,
    placement::Class,
    private_network::Attachment,
};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, NewInstance, PoolAccess, Requester, Scope};
use capsid_worker as worker;

use crate::wake::wake;

// As many as a pool has members.
const MAX_FORKS: usize = 256;

// Starts new sandboxes from a checkpoint.
pub fn fork_checkpoint(
    context: &mut Context<'_>,
    target: String,
    request: ForkRequest,
) -> Result<Fork> {
    if let Some(fork) = context.store.replay_fork(&target, false, &request)? {
        return Ok(fork);
    }

    check(&request)?;
    let record = context.store.find_forkable_checkpoint(&target)?;
    let mut fork = accepted(context.store, target, request);
    fork.checkpoint = Some(record.id);
    start(context, &mut fork, &record)?;
    Ok(fork)
}

// Captures a sandbox, which runs on, and starts new ones from where it was. One
// that sleeps wakes first.
pub fn fork_instance(
    context: &mut Context<'_>,
    target: String,
    request: ForkRequest,
) -> Result<Fork> {
    if let Some(fork) = context.store.replay_fork(&target, true, &request)? {
        return Ok(fork);
    }

    check(&request)?;
    if request.queued {
        return Err(Error::invalid(
            "only the forks of a checkpoint wait for room one by one",
        ));
    }

    let instance = context.store.find_instance(&target)?;
    context
        .store
        .pool_access(instance.id, PoolAccess::Lifecycle)?;
    if context.store.management_busy(instance.id)? {
        return Err(Error::conflict(
            "instance is owned by a file-management operation",
        ));
    }

    // What the forks ask for is refused before the capture, not after it.
    template(context.store, &request, instance.spec.clone())?;
    let mut fork = accepted(context.store, target, request);
    fork.source = Some(instance.id);
    if instance.asleep() {
        wake(context, instance.id, Class::Urgent)?;
        context.store.put_fork(&fork)?;
    } else {
        context.store.capture_fork(&mut fork, context.wall)?;
    }
    Ok(fork)
}

fn check(request: &ForkRequest) -> Result<()> {
    let names = &request.names;
    range::check(
        "the number of forks in a request",
        names.len(),
        1..=MAX_FORKS,
    )?;
    if names.iter().collect::<BTreeSet<_>>().len() < names.len() {
        return Err(Error::invalid("each fork needs a name of its own"));
    }

    if request.queued && names.len() > 1 {
        return Err(Error::invalid("a queued fork is requested alone"));
    }
    Ok(())
}

fn accepted(store: &ControllerStore, target: String, request: ForkRequest) -> Fork {
    Fork {
        request,
        target,
        project: store.project(),
        created_by: store.actor().cloned(),
        source: None,
        checkpoint: None,
        instances: Vec::new(),
        state: State::Capturing,
    }
}

// The spec of the forks, but for their names.
fn template(
    store: &ControllerStore,
    request: &ForkRequest,
    mut spec: InstanceSpec,
) -> Result<InstanceSpec> {
    if let Some(rules) = &request.placement {
        spec.placement = Valid::create(rules.clone())?.into_inner();
    }

    spec.private_network = attachment(store, &spec, request.network.as_deref())?;
    limit_ledgers(&mut spec.ledgers, &request.append_ledgers)?;
    // No replica of the service takes a fork's place.
    spec.rebuild = None;
    Ok(spec)
}

fn limit_ledgers(bindings: &mut [ledger::Binding], append: &[Name]) -> Result<()> {
    if let Some(unbound) = append
        .iter()
        .find(|name| !bindings.iter().any(|binding| binding.name == **name))
    {
        return Err(Error::invalid(format!(
            "the sandbox to fork binds no ledger {unbound}"
        )));
    }

    for binding in bindings {
        // A fork is no replica of the service.
        binding.reader = None;
        binding.assign = false;
        binding.followers = None;
        if !append.contains(&binding.name) {
            binding.access = ledger::Access::Read;
        }
    }
    Ok(())
}

// What a fork keeps of its source's place on a private network: on another
// network, all of it; on the source's own, only the services it calls, since
// a copy of a database answering beside it would split its data.
fn attachment(
    store: &ControllerStore,
    template: &InstanceSpec,
    network: Option<&str>,
) -> Result<Option<Attachment>> {
    let Some(mut attachment) = template.private_network.clone() else {
        return match network {
            Some(_) => Err(Error::conflict(
                "the sandbox to fork is on no private network",
            )),
            None => Ok(None),
        };
    };
    if let Some(network) = network {
        let network = store.find_private_network(network)?;
        attachment.network = network.id;
        network.validate_attachment(&attachment)?;
    } else {
        attachment.provide.clear();
        attachment.callers.clear();
        attachment.http.clear();
    }
    Ok(Some(attachment))
}

fn start(context: &mut Context<'_>, fork: &mut Fork, record: &Checkpoint) -> Result<()> {
    let manifest = record
        .manifest
        .as_ref()
        .ok_or_else(|| Error::conflict("checkpoint has no complete manifest"))?;
    let template = template(context.store, &fork.request, manifest.spec.clone())?;
    if !matches!(
        record.state,
        checkpoint::State::Sealing | checkpoint::State::Ready
    ) {
        return Err(Error::conflict("checkpoint is not ready to fork"));
    }

    worker::validate_launch(context.root, &template)?;
    let candidates = restore_candidates(context.root, context.store, record, manifest)?;
    if candidates.is_empty() {
        return Err(Error::busy(if record.state == checkpoint::State::Sealing {
            "the checkpoint forks only on the worker that holds it until it is ready"
        } else {
            "no online worker can restore this checkpoint"
        }));
    }

    // Forks stay beside the checkpoint's files unless placed elsewhere.
    let placed = fork.request.placement.is_some();
    let queued = fork.request.queued;
    let instances: Vec<_> = fork
        .request
        .names
        .iter()
        .map(|name| {
            let mut spec = template.clone();
            spec.name = name.clone();
            let new = NewInstance::new(fork.request.creation(name), spec, context.wall)
                .fork(record.id)
                .queued(queued);
            if placed {
                new.scheduled(&candidates)
            } else {
                new.targeted(record.holder, &candidates)
            }
        })
        .collect();
    Ok(context.store.start_fork(fork, instances)?)
}

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for fork in context.store.list_active_forks()? {
        let id = fork.request.request_id;
        context.store.act_for(Requester {
            scope: Scope::Project(fork.project),
            home: None,
            actor: fork.created_by.clone(),
        });
        let advanced = advance(context, fork);
        context.store.act_for(Requester::controller());
        context.failures.isolate("fork", id, advanced)?;
    }
    Ok(())
}

fn advance(context: &mut Context<'_>, mut fork: Fork) -> Result<()> {
    match &fork.state {
        State::Capturing => match capture(context, &mut fork) {
            Err(error) if !error.is_infrastructure() => {
                let (category, reason) = (error.category(), reason::of(&error));
                end(context, fork, State::Failed { category, reason })
            }
            captured => captured,
        },
        State::Starting => settle(context, fork),
        State::Undoing { category, reason } => {
            let ended = State::Failed {
                category: *category,
                reason: reason.clone(),
            };
            if undone(context, &fork)? {
                end(context, fork, ended)?;
            }
            Ok(())
        }
        State::Started | State::Failed { .. } => Ok(()),
    }
}

fn end(context: &mut Context<'_>, mut fork: Fork, state: State) -> Result<()> {
    fork.state = state;
    Ok(context.store.end_fork(&fork, context.wall)?)
}

fn capture(context: &mut Context<'_>, fork: &mut Fork) -> Result<()> {
    let Some(record) = context.store.get_fork_checkpoint(fork)? else {
        return capture_source(context, fork);
    };
    match &record.state {
        checkpoint::State::Creating
        | checkpoint::State::Captured
        | checkpoint::State::Restoring { .. } => Ok(()),
        // Other workers read the sealed files.
        checkpoint::State::Sealing if fork.request.placement.is_some() => Ok(()),
        // Once it is sealed, other workers may have the room.
        checkpoint::State::Sealing => patient(start(context, fork, &record)),
        checkpoint::State::Ready => start(context, fork, &record),
        checkpoint::State::Failed { error, .. } => Err(Error::internal(format!(
            "the sandbox could not be captured: {error}"
        ))),
        checkpoint::State::Deleting | checkpoint::State::Deleted => Err(Error::conflict(
            "the checkpoint that was taken for the fork was removed",
        )),
    }
}

// Tries again later what has to wait.
fn patient(result: Result<()>) -> Result<()> {
    match result {
        Err(error) if error.is_busy() => Ok(()),
        result => result,
    }
}

// Captures the sandbox once it woke.
fn capture_source(context: &mut Context<'_>, fork: &mut Fork) -> Result<()> {
    let source = fork
        .source
        .ok_or_else(|| Error::corrupt("the fork has neither a checkpoint nor a sandbox"))?;
    let instance = context.store.find_instance(source)?;
    if instance.asleep() {
        return patient(wake(context, source, Class::Urgent).map(drop));
    }

    match &instance.observed {
        ObservedState::Running { .. } if instance.sleep.is_none() => {
            Ok(context.store.capture_fork(fork, context.wall)?)
        }
        _ if instance.desired == DesiredState::Running && !instance.observed.ended() => Ok(()),
        _ => Err(Error::conflict(
            "the sandbox stopped before it could be captured",
        )),
    }
}

// Every fork runs or none is left, but for one that waited for room alone.
fn settle(context: &mut Context<'_>, mut fork: Fork) -> Result<()> {
    let mut started = true;
    let mut failed = None;
    let operations = context.store.list_fork_operations(&fork)?;
    for (name, operation) in fork.request.names.iter().zip(operations) {
        match operation.state {
            OperationState::Complete => {}
            OperationState::Pending => started = false,
            OperationState::Failed { reason, category } => {
                failed.get_or_insert_with(|| {
                    let reason = format!("fork {name} failed to start: {reason}");
                    (
                        category.unwrap_or(Category::Internal),
                        reason::truncate(&reason),
                    )
                });
            }
        }
    }

    match failed {
        Some((category, reason)) if fork.request.queued => {
            end(context, fork, State::Failed { category, reason })
        }
        Some((category, reason)) => {
            fork.state = State::Undoing { category, reason };
            Ok(context.store.undo_fork(&fork, context.wall)?)
        }
        None if started => end(context, fork, State::Started),
        None => Ok(()),
    }
}

fn undone(context: &Context<'_>, fork: &Fork) -> Result<bool> {
    for id in &fork.instances {
        match context.store.find_instance(*id) {
            Ok(instance) if instance.observed == ObservedState::Removed => {}
            Ok(_) => return Ok(false),
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{
        RequestId,
        private_network::{NetworkSpec, ServicePort},
        time::UnixMillis,
    };
    use capsid_store::testing;

    use super::*;

    fn template(network: capsid_model::NetworkId) -> serde_json::Result<InstanceSpec> {
        serde_json::from_value(serde_json::json!({
            "name":"db","image":format!("sha256:{}", "a".repeat(64)),"argv":["app"],
            "environment":{},"resources":capsid_model::Resources::default(),
            "private_network":{
                "network":network,"provide":["db:5432"],"allow":["cache:6379"],
                "callers":["instance/web"]
            }
        }))
    }

    #[test]
    fn test_a_fork_calls_the_sources_services_unless_it_names_a_network() -> Result {
        let mut store = testing::store()?;
        let spec = |name: &str, services: &[&str]| -> Result<Valid<NetworkSpec>> {
            Ok(Valid::create(NetworkSpec {
                name: name.parse()?,
                services: services
                    .iter()
                    .map(|port| port.parse())
                    .collect::<capsid_model::Result<_>>()?,
                holders: Default::default(),
                addresses: Default::default(),
                imports: Default::default(),
            })?)
        };
        let source = store.create_private_network(
            RequestId::new(),
            spec("app", &["db:5432", "cache:6379"])?,
            UnixMillis::now(),
        )?;
        store.create_private_network(
            RequestId::new(),
            spec("copy", &["db:5432", "cache:6379"])?,
            UnixMillis::now(),
        )?;
        store.create_private_network(
            RequestId::new(),
            spec("small", &["cache:6379"])?,
            UnixMillis::now(),
        )?;
        let template = template(source.id)?;

        let Some(caller) = attachment(&store, &template, None)? else {
            panic!("the fork lost its network");
        };
        assert_eq!(caller.network, source.id);
        assert!(caller.provide.is_empty() && caller.callers.is_empty());
        assert_eq!(caller.allow, vec!["cache:6379".parse::<ServicePort>()?]);

        let Some(moved) = attachment(&store, &template, Some("copy"))? else {
            panic!("the fork lost its network");
        };
        assert_ne!(moved.network, source.id);
        assert_eq!(moved.provide, vec!["db:5432".parse::<ServicePort>()?]);
        assert!(attachment(&store, &template, Some("small")).is_err());
        Ok(())
    }
}
