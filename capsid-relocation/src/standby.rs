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
        let made = choose(context, &instance).and_then(|node| {
            context.store.prepare_standby(instance.id, node)?;
            Ok(())
        });
        match made {
            Err(error) if error.is_infrastructure() => return Err(error),
            Err(error) => context
                .store
                .explain_standby(instance.id, reason::of(&error))?,
            Ok(()) => {}
        }
    }
    Ok(())
}

// The worker for a standby, if it can be under another value of the label that
// the sandbox's rules spread by.
fn choose(context: &Context<'_>, instance: &Instance) -> Result<NodeId> {
    let checkpoint = context
        .store
        .resumable_checkpoint(instance)?
        .ok_or_else(|| Error::busy("the sandbox is not at rest"))?;
    let candidates = moves::copy_candidates(context, &checkpoint)?;
    if let Some(key) = &instance.spec.placement.spread {
        let online = placement_candidates(context.root, context.store)?;
        let own = online
            .iter()
            .find(|candidate| candidate.node == instance.worker)
            .and_then(|candidate| label(candidate, key));
        let mut apart = candidates.clone();
        apart.retain(|candidate| {
            let value = label(candidate, key);
            value.is_some() && value != own
        });
        match context
            .store
            .place_relocation(instance, None, false, &apart)
        {
            Err(error) if !error.is_infrastructure() => {}
            placed => return Ok(placed?),
        }
    }
    Ok(context
        .store
        .place_relocation(instance, None, false, &candidates)?)
}

fn label<'a>(candidate: &'a Candidate, key: &str) -> Option<&'a str> {
    candidate.report.scheduling.as_ref()?.labels.get(key)
}
