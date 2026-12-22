use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_model::{Instance, NodeId};
use capsid_placement::Candidate;
use capsid_protocol::reason;

use crate::moves;

// Gives each sandbox that has slept for a while the standby it asks for, and
// follows the standbys there are.
pub(crate) fn sweep(context: &mut Context<'_>) -> Result<()> {
    context.store.advance_standbys(context.wall)?;
    for instance in context.store.standbys_wanted(context.wall)? {
        match prepare(context, &instance) {
            Err(error) if error.is_infrastructure() => return Err(error),
            Err(error) => {
                context
                    .store
                    .explain_standby(instance.id, reason::of(&error), context.wall)?;
            }
            Ok(()) => {}
        }
    }
    Ok(())
}

fn prepare(context: &mut Context<'_>, instance: &Instance) -> Result<()> {
    let checkpoint = context
        .store
        .get_resumable_checkpoint(instance)?
        .ok_or_else(|| Error::busy("the sandbox is not at rest"))?;
    let candidates = moves::copy_candidates(context, &checkpoint)?;
    let node = choose(context, instance, &candidates)?;
    Ok(context
        .store
        .prepare_standby(instance.id, node, context.wall)?)
}

// The worker for a standby, if it can be under another value of the label that
// the sandbox's rules spread by.
pub(crate) fn choose(
    context: &Context<'_>,
    instance: &Instance,
    candidates: &[Candidate],
) -> Result<NodeId> {
    if let Some(key) = &instance.spec.placement.spread {
        let online = placement_candidates(context.root, context.store)?;
        let own = online
            .iter()
            .find(|candidate| candidate.node == instance.worker)
            .and_then(|candidate| label(candidate, key));
        let mut apart = candidates.to_vec();
        apart.retain(|candidate| {
            let value = label(candidate, key);
            value.is_some() && value != own
        });
        match context
            .store
            .place_relocation(instance, None, false, &apart, context.wall)
        {
            Err(error) if !error.is_infrastructure() => {}
            placed => return Ok(placed?),
        }
    }
    Ok(context
        .store
        .place_relocation(instance, None, false, candidates, context.wall)?)
}

fn label<'a>(candidate: &'a Candidate, key: &str) -> Option<&'a str> {
    candidate.report.scheduling.as_ref()?.labels.get(key)
}
