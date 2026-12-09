use capsid_controller::Context;
use capsid_core::Category;
use capsid_error::Result;
use capsid_model::{Instance, RequestId, relocation::MoveRequest};
use capsid_protocol::reason;

use crate::{moves, volumes};

// Advances every move by a step.
pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for record in context.store.list_active_relocations()? {
        let mut next = record.clone();
        match moves::step(context, &mut next) {
            Ok(()) => next.blocked = None,
            Err(error) if error.is_infrastructure() => return Err(error),
            // A full target waits for room, like a busy one.
            Err(error) if matches!(error.category(), Category::Busy | Category::QuotaExceeded) => {
                next.blocked = Some(reason::of(&error));
            }
            Err(error) => {
                next.blocked = None;
                next.state = moves::fail(next.state, &error);
            }
        }

        if next != record {
            context.store.advance_relocation(&record, &next)?;
        }
    }
    Ok(())
}

// Starts the moves that drains and lost workers ask for.
pub fn sweep(context: &mut Context<'_>) -> Result<()> {
    context.store.settle_lost_workers()?;
    volumes::poll(context)?;
    let drains = context
        .store
        .drain_moves()?
        .into_iter()
        .map(|(drain, instance)| (Some(drain), instance));
    // Checkpoints run one at a time; the next poll starts the next move.
    start_moves(context, drains, true)?;
    // A sandbox with volumes and a restart policy on a lost worker comes back
    // through a move that restores its volumes; one try each.
    let recoveries = context
        .store
        .recovery_moves()?
        .into_iter()
        .map(|instance| (None, instance));
    start_moves(context, recoveries, false)
}

// Creates a move for each instance; a busy store skips the instance, or ends
// the round when `stop_when_busy` is set.
fn start_moves(
    context: &mut Context<'_>,
    instances: impl IntoIterator<Item = (Option<RequestId>, Instance)>,
    stop_when_busy: bool,
) -> Result<()> {
    for (drain, instance) in instances {
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: None,
            force: false,
        };
        match context
            .store
            .create_relocation(instance.id, &request, drain)
        {
            Err(error) if error.is_busy() && stop_when_busy => break,
            Err(error) if error.is_busy() => {}
            result => {
                result?;
            }
        }
    }
    Ok(())
}
