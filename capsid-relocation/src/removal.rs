use capsid_controller::Context;
use capsid_error::Result;

// Removes the sandboxes that were to go once they stopped.
pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for instance in context.store.list_leaving_instances()? {
        if !context.store.restart_ready(&instance)? {
            continue;
        }

        let removed = context.store.remove_stopped(instance.id, context.wall);
        context.failures.isolate(
            "removal of instance",
            instance.id,
            removed.map_err(Into::into),
        )?;
    }
    Ok(())
}
