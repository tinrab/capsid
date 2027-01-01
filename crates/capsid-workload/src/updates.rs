use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{
    DesiredState, Instance, InstanceId, ObservedState, OperationKind, RequestId,
    run::State as RunState,
    time::UnixMillis,
    workload::{Replica, Rollout, UpdatePhase, UpdateStrategy, Workload},
};
use capsid_protocol::reason;

use crate::{
    private_calls, publishers,
    sources::{self, Launched},
};

pub fn remove_launch(
    context: &mut Context<'_>,
    request: RequestId,
    stop: RequestId,
    remove: RequestId,
) -> Result<bool> {
    if let Some(creation) = context.store.get_creation(request)? {
        let instance = creation.instance;
        if !forget_sleep(context, &instance)? {
            return Ok(false);
        }

        match instance.observed {
            ObservedState::Removed => return Ok(true),
            _ if instance.desired == DesiredState::Absent => {}
            _ if instance.observed.ended() => {
                remove_stopped(context, &instance, remove)?;
            }
            _ => {
                // A replica that hands over stops once it answered.
                context
                    .store
                    .stop_replica(instance.id, stop, context.wall)?;
            }
        }
        return Ok(false);
    }

    if let Some(intent) = context.store.get_run_intent(request)?
        && matches!(intent.state, RunState::Pending { .. })
    {
        context.store.cancel_run(request, context.wall)?;
    }
    Ok(true)
}

// Discards the checkpoint that an instance about to go sleeps in; false while
// the instance is still falling asleep or waking.
fn forget_sleep(context: &mut Context<'_>, instance: &Instance) -> Result<bool> {
    if instance.sleep.is_none() {
        return Ok(true);
    }

    match context.store.discard_sleep(instance.id, context.wall) {
        Ok(()) => Ok(true),
        Err(error) if error.is_busy() => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn remove_stopped(context: &mut Context<'_>, instance: &Instance, remove: RequestId) -> Result<()> {
    if context
        .store
        .capture_service_completion(instance, context.wall)?
    {
        context
            .store
            .service_request(instance.id, remove, OperationKind::Remove, context.wall)?;
    }
    Ok(())
}

struct Update<'a> {
    workload: &'a Workload,

    replica: &'a Replica,

    rollout: &'a Rollout,
}

impl Update<'_> {
    fn enter(
        &self,
        context: &mut Context<'_>,
        phase: UpdatePhase,
        promote: Option<InstanceId>,
    ) -> Result<()> {
        context.store.advance_rollout(
            self.workload.id,
            self.replica.id,
            self.rollout,
            phase,
            promote,
            context.wall,
        )?;
        Ok(())
    }

    // The candidate can't start yet; written only when the reason changes.
    fn wait(&self, context: &mut Context<'_>, blocked: Option<String>) -> Result<()> {
        if matches!(&self.rollout.phase, UpdatePhase::Preparing { blocked: current } if *current == blocked)
        {
            return Ok(());
        }
        self.enter(context, UpdatePhase::Preparing { blocked }, None)
    }

    fn blocked(&self, context: &Context<'_>, point: &str) -> Result<bool> {
        fault::blocked(context.root, point, self.rollout.selection.run_request)
    }

    fn start(&self, context: &mut Context<'_>) -> Result<()> {
        let deadline = context.wall.after(self.rollout.settings.ready_timeout_ms);
        self.enter_starting(context, Some(deadline))
    }

    fn enter_starting(
        &self,
        context: &mut Context<'_>,
        deadline_at: Option<UnixMillis>,
    ) -> Result<()> {
        let phase = UpdatePhase::Starting {
            deadline_at,
            ready_since: None,
        };
        self.enter(context, phase, None)
    }
}

pub fn poll(
    context: &mut Context<'_>,
    workload: &Workload,
    replica: &Replica,
    rollout: &Rollout,
) -> Result<()> {
    let update = Update {
        workload,
        replica,
        rollout,
    };
    let Err(error) = advance(context, &update) else {
        return Ok(());
    };
    if error.is_infrastructure() {
        return Err(error);
    }

    match &rollout.phase {
        // A surge replica waits for a worker and for room in the project's quota.
        UpdatePhase::Preparing { .. } if error.is_temporary_refusal() => {
            update.wait(context, Some(reason::of(&error)))
        }
        UpdatePhase::Retiring | UpdatePhase::Aborting { .. } => Err(error),
        _ => {
            let reason = reason::of(&error);
            update.enter(context, UpdatePhase::Aborting { reason }, None)
        }
    }
}

fn advance(context: &mut Context<'_>, update: &Update<'_>) -> Result<()> {
    let rollout = update.rollout;
    let candidate = context
        .store
        .get_creation(rollout.selection.run_request)?
        .map(|value| value.instance);
    let old = context.store.find_instance(rollout.previous_instance)?;
    if matches!(
        rollout.phase,
        UpdatePhase::Preparing { .. } | UpdatePhase::Starting { .. }
    ) && context.store.manually_stopped(&old)?
    {
        return Err(Error::conflict(
            "serving instance was manually stopped during rollout",
        ));
    }

    match &rollout.phase {
        UpdatePhase::Preparing { .. } => prepare(context, update, candidate, &old),
        UpdatePhase::Starting {
            deadline_at,
            ready_since,
        } => watch(context, update, candidate, &old, *deadline_at, *ready_since),
        UpdatePhase::Switching | UpdatePhase::Draining { .. } => {
            switch(context, update, candidate, &old)
        }
        UpdatePhase::Retiring => {
            if update.blocked(context, "rollout_retiring")?
                || !remove_launch(
                    context,
                    rollout.previous.run_request,
                    rollout.stop,
                    rollout.remove,
                )?
            {
                return Ok(());
            }
            update.enter(context, UpdatePhase::Succeeded, None)
        }
        UpdatePhase::Aborting { reason } => {
            if update.blocked(context, "rollout_aborting")?
                || !remove_launch(
                    context,
                    rollout.selection.run_request,
                    rollout.cancel_stop,
                    rollout.cancel_remove,
                )?
            {
                return Ok(());
            }

            let reason = reason.clone();
            update.enter(context, UpdatePhase::Failed { reason }, None)
        }
        UpdatePhase::Succeeded | UpdatePhase::Failed { .. } => Ok(()),
    }
}

fn prepare(
    context: &mut Context<'_>,
    update: &Update<'_>,
    candidate: Option<Instance>,
    old: &Instance,
) -> Result<()> {
    let rollout = update.rollout;
    if update.blocked(context, "rollout_accepted")? {
        return Ok(());
    }

    if candidate.is_some() {
        return update.start(context);
    }

    if rollout.settings.strategy == UpdateStrategy::StopBeforeStart {
        if !forget_sleep(context, old)? {
            return Ok(());
        }

        context
            .store
            .stop_replica(old.id, rollout.stop, context.wall)?;
        if !old.observed.ended() {
            return Ok(());
        }

        if !context.store.restart_ready(old)? {
            return Err(Error::busy(
                "the previous execution still owns exclusive storage",
            ));
        }
    }

    let revision = context
        .store
        .find_workload_revision(rollout.selection.revision)?;
    if update.blocked(context, "rollout_capacity")? {
        return Err(Error::busy("insufficient replacement capacity (injected)"));
    }

    context.store.request_revision_source(revision.id)?;
    if update.blocked(context, "rollout_before_create")? {
        return Ok(());
    }

    match sources::launch(
        context,
        update.workload,
        &revision,
        update.replica,
        rollout.selection.run_request,
    )? {
        Launched::Created(_) => update.start(context),
        Launched::Waiting(reason) => update.wait(context, reason),
    }
}

// Watches the candidate until it takes over, which it does only after staying
// ready for `min_healthy_ms` and taking the shards of the instance it replaces.
fn watch(
    context: &mut Context<'_>,
    update: &Update<'_>,
    candidate: Option<Instance>,
    old: &Instance,
    deadline_at: Option<UnixMillis>,
    ready_since: Option<UnixMillis>,
) -> Result<()> {
    if update.blocked(context, "rollout_created")? {
        return Ok(());
    }

    let candidate = candidate.ok_or_else(|| Error::internal("candidate instance disappeared"))?;
    match (deadline_at, candidate.observed.awaits_files()) {
        (None, true) => return Ok(()),
        (Some(_), true) => return update.enter_starting(context, None),
        (None, false) => return update.start(context),
        (Some(_), false) => {}
    }

    let expired = deadline_at.is_some_and(|deadline| deadline.reached_by(context.wall));
    let serves = candidate.serves_traffic();
    if ready_since.is_none() && expired && !serves {
        return Err(Error::timed_out(format!(
            "candidate startup/readiness deadline expired; {}",
            candidate.observed
        )));
    }

    let healthy_ms = update.rollout.settings.min_healthy_ms;
    if serves {
        match ready_since {
            None if healthy_ms > 0 => {
                let phase = UpdatePhase::Starting {
                    deadline_at,
                    ready_since: Some(context.wall),
                };
                return update.enter(context, phase, None);
            }
            Some(since) if !since.after(healthy_ms).reached_by(context.wall) => return Ok(()),
            _ => {}
        }

        if !context
            .store
            .takes_shards(old.id, &candidate, expired, context.wall)?
        {
            return Ok(());
        }

        if update.blocked(context, "rollout_ready")? {
            return Ok(());
        }

        return update.enter(context, UpdatePhase::Switching, Some(candidate.id));
    }

    if ready_since.is_some() {
        return Err(Error::conflict(format!(
            "candidate stopped being ready within min_healthy_ms ({healthy_ms} ms): {}",
            candidate.observed
        )));
    }

    if candidate.observed.ended() || matches!(candidate.observed, ObservedState::Unknown { .. }) {
        return Err(Error::conflict(format!(
            "candidate failed readiness or startup: {}",
            candidate.observed
        )));
    }
    Ok(())
}

fn switch(
    context: &mut Context<'_>,
    update: &Update<'_>,
    candidate: Option<Instance>,
    old: &Instance,
) -> Result<()> {
    let rollout = update.rollout;
    if update.blocked(context, "rollout_promoted")? {
        return Ok(());
    }

    let candidate = candidate.ok_or_else(|| Error::internal("promoted candidate disappeared"))?;
    if context.store.manually_stopped(&candidate)? {
        return update.enter(context, UpdatePhase::Retiring, None);
    }

    if !candidate.serves_traffic() {
        return Err(Error::conflict(
            "promoted candidate lost readiness before retirement",
        ));
    }

    if !traffic_moved(context, update, &candidate, old)? {
        return Ok(());
    }

    if matches!(rollout.phase, UpdatePhase::Switching) {
        let deadline_at = context.wall.after(rollout.settings.drain_timeout_ms);
        update.enter(context, UpdatePhase::Draining { deadline_at }, None)
    } else {
        update.enter(context, UpdatePhase::Retiring, None)
    }
}

fn traffic_moved(
    context: &Context<'_>,
    update: &Update<'_>,
    candidate: &Instance,
    old: &Instance,
) -> Result<bool> {
    let rollout = update.rollout;
    let revision = context
        .store
        .find_workload_revision(rollout.selection.revision)?;
    let draining = matches!(&rollout.phase, UpdatePhase::Draining { deadline_at }
        if !deadline_at.reached_by(context.wall));
    if draining
        && (!private_calls::finished(context.store, old)
            || context.store.instance_owns_durable_shards(old.id)?)
    {
        return Ok(false);
    }

    if revision.spec.launch.published_ports.is_empty() {
        return Ok(true);
    }

    let Some(publication) =
        publishers::acknowledged(context.root, context.store, update.workload.id)?
    else {
        return Ok(false);
    };
    let promoted = publication.targets.iter().any(|target| {
        target.revision == rollout.selection.revision
            && target.instance == candidate.id
            && target.attempt == candidate.attempt
    });
    if !promoted
        || publication
            .targets
            .iter()
            .any(|target| target.instance == old.id)
    {
        return Ok(false);
    }

    let connected = publication
        .connections
        .get(&old.attempt)
        .is_some_and(|count| *count > 0);
    Ok(!(draining && connected))
}
