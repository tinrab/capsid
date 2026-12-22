use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_model::Instance;
use capsid_protocol::reason;

use crate::{moves, standby};

// Saves the running sandboxes whose standby asks for it now, follows the saves
// there are, and has the sandboxes whose worker is gone go on from theirs.
pub(crate) fn sweep(context: &mut Context<'_>) -> Result<()> {
    context.store.advance_saves(context.wall)?;
    resume(context)?;
    for instance in context.store.saves_due(context.wall)? {
        match save(context, &instance) {
            Err(error) if error.is_infrastructure() => return Err(error),
            // What is in the way passes by itself.
            Err(error) if error.is_busy() => {}
            Err(error) => {
                let reason = reason::of(&error);
                context
                    .store
                    .explain_save(instance.id, reason, context.wall)?;
            }
            Ok(()) => {}
        }
    }
    Ok(())
}

fn save(context: &mut Context<'_>, instance: &Instance) -> Result<()> {
    let candidates = moves::capturing_candidates(context, instance)?;
    if candidates.is_empty() {
        return Err(Error::conflict(moves::NOWHERE));
    }

    let node = standby::choose(context, instance, &candidates)?;
    Ok(context.store.take_save(instance.id, node, context.wall)?)
}

fn resume(context: &mut Context<'_>) -> Result<()> {
    let interrupted = context.store.interrupted()?;
    if interrupted.is_empty() {
        return Ok(());
    }

    let candidates = placement_candidates(context.root, context.store)?;
    for instance in interrupted {
        let resumed = context
            .store
            .resume_saved(instance.id, &candidates, context.wall);
        match resumed {
            Err(error) if error.is_infrastructure() => return Err(error.into()),
            Err(error) => {
                context
                    .store
                    .explain_resume(instance.id, reason::of(&error), context.wall)?;
            }
            Ok(()) => {}
        }
    }
    Ok(())
}
