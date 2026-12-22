use capsid_controller::Context;
use capsid_error::Result;
use capsid_protocol::reason;

use crate::{moves, saves, standby, volumes};

// Advances every move by a step.
pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for record in context.store.list_active_relocations()? {
        let mut next = record.clone();
        match moves::step(context, &mut next) {
            Ok(()) => next.blocked = None,
            Err(error) if error.is_infrastructure() => return Err(error),
            // A full target waits for room, like a busy one.
            Err(error) if error.is_temporary_refusal() => {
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

// Starts the moves that drains and lost workers ask for, and looks after the
// standbys.
pub fn sweep(context: &mut Context<'_>) -> Result<()> {
    context.store.settle_lost_workers(context.wall)?;
    volumes::poll(context)?;
    let mut wanted = context.store.drain_moves()?;
    // A sandbox with volumes on a lost worker comes back through a move that
    // restores its volumes from backups; one try for each loss.
    wanted.extend(context.store.recovery_moves()?);
    for wanted in wanted {
        match context
            .store
            .create_relocation(wanted.instance.id, Some(wanted.cause))
        {
            Err(error) if error.is_busy() => {}
            result => {
                result?;
            }
        }
    }

    saves::sweep(context)?;
    standby::sweep(context)
}
