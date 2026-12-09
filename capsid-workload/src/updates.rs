use std::io;

use capsid_controller::Context;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateLayout;
use capsid_model::{
    DesiredState, Instance, InstanceId, ObservedState, OperationKind, RequestId,
    logs::{LogStream, RetainedLog},
    run::State as RunState,
    workload::{Placement, Replica, Rollout, UpdatePhase, UpdateStrategy, Workload},
};
use capsid_placement::{Demand, reservation::Footprint};
use capsid_protocol::reason;

use crate::{
    publishers,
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
        match instance.observed {
            ObservedState::Removed => return Ok(true),
            _ if instance.desired == DesiredState::Absent => {}
            ObservedState::Stopped { .. } | ObservedState::Failed { .. } => {
                remove_stopped(context, &instance, remove)?;
            }
            _ => {
                context
                    .store
                    .service_request(instance.id, stop, OperationKind::Stop)?;
            }
        }
        return Ok(false);
    }

    if let Some(intent) = context.store.get_run_intent(request)?
        && matches!(intent.state, RunState::Pending { .. })
    {
        context.store.cancel_run(request)?;
    }
    Ok(true)
}

fn remove_stopped(context: &mut Context<'_>, instance: &Instance, remove: RequestId) -> Result<()> {
    if instance.worker.is_some() {
        if context.store.capture_remote_service_completion(instance)? {
            context
                .store
                .service_request(instance.id, remove, OperationKind::Remove)?;
        }
        return Ok(());
    }

    if !context.worker.instance_terminated(instance)? {
        return Ok(());
    }

    let directory = context.root.attempt(instance.attempt);
    let read = |stream: LogStream| -> io::Result<RetainedLog> {
        Ok(
            capsid_host::read_json_optional(&directory.join(stream.file_name()))?
                .unwrap_or_default(),
        )
    };
    context.store.capture_service_completion(
        instance.id,
        instance.attempt,
        &read(LogStream::Application)?,
        &read(LogStream::Serial)?,
    )?;
    context
        .store
        .service_request(instance.id, remove, OperationKind::Remove)?;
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

    fn blocked(&self, context: &Context<'_>, point: &str) -> Result<bool> {
        fault::run_blocked(context.root, point, self.rollout.selection.run_request)
    }

    fn start(&self, context: &mut Context<'_>) -> Result<()> {
        let deadline = context.boot.after(self.rollout.settings.ready_timeout_ms);
        let phase = UpdatePhase::Starting {
            deadline,
            ready_since: None,
        };
        self.enter(context, phase, None)
    }
}

pub fn poll(context: &mut Context<'_>, workload: &Workload, replica: &Replica) -> Result<()> {
    let Some(rollout) = &replica.rollout else {
        return Ok(());
    };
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
        UpdatePhase::Preparing { .. } if error.is_busy() => {
            let blocked = Some(reason::of(&error));
            update.enter(context, UpdatePhase::Preparing { blocked }, None)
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
            deadline,
            ready_since,
        } => {
            if update.blocked(context, "rollout_created")? {
                return Ok(());
            }

            let candidate =
                candidate.ok_or_else(|| Error::internal("candidate instance disappeared"))?;
            if ready_since.is_none() && deadline.expired_by(&context.boot) {
                return Err(Error::timed_out(format!(
                    "candidate startup/readiness deadline expired; {}",
                    candidate.observed
                )));
            }

            let healthy_ms = rollout.settings.min_healthy_ms;
            if candidate.serves_traffic() {
                // The candidate takes over only after staying ready this long.
                match ready_since {
                    None if healthy_ms > 0 => {
                        let phase = UpdatePhase::Starting {
                            deadline: deadline.clone(),
                            ready_since: Some(context.boot.clone()),
                        };
                        return update.enter(context, phase, None);
                    }
                    Some(since) if !since.after(healthy_ms).expired_by(&context.boot) => {
                        return Ok(());
                    }
                    _ => {}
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

            if matches!(
                candidate.observed,
                ObservedState::Failed { .. }
                    | ObservedState::Stopped { .. }
                    | ObservedState::Unknown { .. }
            ) {
                return Err(Error::conflict(format!(
                    "candidate failed readiness or startup: {}",
                    candidate.observed
                )));
            }
            Ok(())
        }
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
        context
            .store
            .service_request(old.id, rollout.stop, OperationKind::Stop)?;
        if !matches!(
            old.observed,
            ObservedState::Stopped { .. } | ObservedState::Failed { .. }
        ) {
            return Ok(());
        }

        if !context.instance_terminated(old)? || context.management.busy(old.id) {
            return Err(Error::busy(
                "previous execution or management VM still owns exclusive storage",
            ));
        }
    }

    let revision = context
        .store
        .find_workload_revision(rollout.selection.revision)?;
    if update.blocked(context, "rollout_capacity")? {
        return Err(Error::busy("insufficient replacement capacity (injected)"));
    }

    if matches!(revision.spec.placement, Placement::Local) {
        let instances = context.store.all_instances()?;
        context.worker.admit_replacement(
            Footprint::from(&Demand::from(&revision.spec.launch)),
            &instances,
        )?;
    }

    context.store.request_revision_source(revision.id)?;
    if update.blocked(context, "rollout_before_create")? {
        return Ok(());
    }

    let launched = match sources::launch(
        context,
        update.workload,
        &revision,
        update.replica,
        rollout.selection.run_request,
    ) {
        Ok(launched) => launched,
        // A surge replica waits for room in the project's quota.
        Err(error) if error.category() == Category::QuotaExceeded => {
            let blocked = Some(reason::of(&error));
            if matches!(&rollout.phase, UpdatePhase::Preparing { blocked: current } if *current == blocked)
            {
                return Ok(());
            }
            return update.enter(context, UpdatePhase::Preparing { blocked }, None);
        }
        Err(error) => return Err(error),
    };
    let blocked = match launched {
        Launched::Created(_) => return update.start(context),
        Launched::Waiting(reason) => reason,
    };
    if matches!(&rollout.phase, UpdatePhase::Preparing { blocked: current } if *current == blocked)
    {
        Ok(())
    } else {
        update.enter(context, UpdatePhase::Preparing { blocked }, None)
    }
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
        let deadline = context.boot.after(rollout.settings.drain_timeout_ms);
        update.enter(context, UpdatePhase::Draining { deadline }, None)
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

    let draining = matches!(&rollout.phase, UpdatePhase::Draining { deadline }
        if !deadline.expired_by(&context.boot));
    let connected = publication
        .connections
        .get(&old.attempt)
        .is_some_and(|count| *count > 0);
    Ok(!(draining && connected))
}
