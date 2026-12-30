mod calls;
mod steps;

use std::collections::BTreeMap;

use capsid_authority::Changed;
use capsid_controller::Context;
use capsid_error::Result;
use capsid_model::{
    DesiredState, FunctionId, Instance, ObservedState, ProjectId, RequestId,
    function::{Function, MAX_START_FAILURES, Runner, RunnerState, State},
    run::State as RunState,
    time::{RetryPolicy, UnixMillis},
};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, Interruption};

pub use self::{
    calls::{Step, answers, follow, input_part, next, report, result_part, set_up_failed, submit},
    steps::{receive, record_step, send, sleep, step},
};
use crate::updates;

const START_BACKOFF: RetryPolicy = RetryPolicy {
    initial_ms: 1_000,
    max_ms: 30_000,
};

pub fn poll(context: &mut Context<'_>, due: &Changed<FunctionId>) -> Result<()> {
    for function in in_turns(context.store.functions_due(due)?) {
        let advanced = poll_function(context, &function);
        context
            .failures
            .isolate("function", function.id, advanced)?;
    }
    Ok(())
}

// The first function of every project comes before the second of any, so that
// a project with many doesn't get all the room first.
fn in_turns(functions: Vec<Function>) -> Vec<Function> {
    let mut turns: BTreeMap<ProjectId, usize> = BTreeMap::new();
    let mut ordered: Vec<(usize, Function)> = functions
        .into_iter()
        .map(|function| {
            let turn = turns.entry(function.project).or_default();
            *turn += 1;
            (*turn, function)
        })
        .collect();
    ordered.sort_by_key(|(turn, _)| *turn);
    ordered.into_iter().map(|(_, function)| function).collect()
}

fn poll_function(context: &mut Context<'_>, function: &Function) -> Result<()> {
    let id = function.id;
    if function.state == State::Active
        && function
            .lease
            .as_ref()
            .is_some_and(|lease| lease.expires_at.reached_by(context.wall))
    {
        context.store.remove_function(id, context.wall)?;
    }

    context.store.schedule_function(id, context.wall)?;
    context.store.time_out_calls(id, context.wall)?;
    for runner in context.store.list_function_runners(id)? {
        poll_runner(context, &runner)?;
    }

    for runner in context.store.size_function(id, context.wall)? {
        begin(context, &runner)?;
    }

    context.store.finish_function_removal(id, context.wall)?;
    context.store.drop_old_revisions(function)?;
    Ok(())
}

// Why a sandbox can run no more calls.
enum End {
    // It went away through no fault of its own.
    Lost(String),

    Failed(String),
}

fn ended(context: &Context<'_>, instance: &Instance) -> Result<Option<End>> {
    if context.store.worker_gone(instance.id)? {
        return Ok(Some(End::Lost("its worker went away".to_owned())));
    }

    Ok(match &instance.observed {
        ObservedState::Unknown { reason } => Some(End::Lost(reason.clone())),
        ObservedState::Interrupted { .. } => Some(End::Lost(instance.observed.to_string())),
        // A sandbox that ended on its own is no longer desired either.
        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            if !context.store.stop_requested(instance.id)? =>
        {
            Some(End::Failed(instance.observed.to_string()))
        }
        ObservedState::Stopped { .. } | ObservedState::Failed { .. } => {
            Some(End::Lost(instance.observed.to_string()))
        }
        ObservedState::Deleting | ObservedState::Removed => {
            Some(End::Lost("its sandbox was removed".to_owned()))
        }
        ObservedState::Pending { .. } | ObservedState::Running { .. } => None,
    })
}

fn poll_runner(context: &mut Context<'_>, runner: &Runner) -> Result<()> {
    if !runner.live() {
        // A sandbox that was asked to stop may still finish its calls.
        if let Some(instance) = context.store.get_runner_instance(runner)?
            && context.store.runner_holds_calls(instance.attempt)?
            && let Some(end) = ended(context, &instance)?
        {
            let reason = match end {
                End::Lost(reason) | End::Failed(reason) => reason,
            };
            context.store.interrupt_runner(
                runner.run_request,
                instance.attempt,
                &Interruption::Lost(reason),
                context.wall,
            )?;
        }

        if updates::remove_launch(
            context,
            runner.run_request,
            runner.stop_request,
            runner.remove_request,
        )? {
            context.store.forget_runner(runner.run_request)?;
        }
        return Ok(());
    }

    let Some(instance) = context.store.get_runner_instance(runner)? else {
        return match context.store.get_run_intent(runner.run_request)? {
            None => begin(context, runner),
            Some(intent) => match intent.state {
                RunState::Pending { .. } | RunState::Created { .. } => Ok(()),
                RunState::Failed { reason } => {
                    fail(context.store, runner.run_request, &reason, context.wall)
                }
                RunState::Cancelled => Ok(context.store.retire_runner(runner.run_request)?),
            },
        };
    };
    let end = ended(context, &instance)?;
    if end.is_none() && instance.desired != DesiredState::Running {
        return Ok(context.store.retire_runner(runner.run_request)?);
    }

    match (runner.state, end) {
        (RunnerState::Starting, None) => match runner.start_deadline_at {
            None => {
                let running = matches!(instance.observed, ObservedState::Running { .. });
                context
                    .store
                    .await_runner(runner.run_request, running, context.wall)?;
            }
            Some(deadline) if deadline.reached_by(context.wall) => {
                fail(
                    context.store,
                    runner.run_request,
                    "its setup took longer than setup_timeout_ms allows",
                    context.wall,
                )?;
            }
            Some(_) => {}
        },
        (RunnerState::Starting | RunnerState::Idle, Some(End::Failed(reason))) => {
            fail(context.store, runner.run_request, &reason, context.wall)?;
        }
        (_, Some(End::Lost(reason))) => context.store.interrupt_runner(
            runner.run_request,
            instance.attempt,
            &Interruption::Lost(reason),
            context.wall,
        )?,
        (_, Some(End::Failed(reason))) => context.store.interrupt_runner(
            runner.run_request,
            instance.attempt,
            &Interruption::Crashed(reason),
            context.wall,
        )?,
        (_, None) => {}
    }
    Ok(())
}

fn begin(context: &mut Context<'_>, runner: &Runner) -> Result<()> {
    match context.store.begin_runner(runner.run_request, context.wall) {
        Ok(()) => Ok(()),
        // The queue of runs has room again soon.
        Err(error) if error.is_busy() => Ok(()),
        Err(error) if error.is_infrastructure() => Err(error.into()),
        Err(error) => fail(
            context.store,
            runner.run_request,
            &reason::of(&error),
            context.wall,
        ),
    }
}

// A sandbox that can't start is tried again, later each time. After several in
// a row, whoever waits for a result hears why there is none.
pub(crate) fn fail(
    store: &mut ControllerStore,
    runner: RequestId,
    reason: &str,
    now: UnixMillis,
) -> Result<()> {
    let retry_at = |failures| now.after(START_BACKOFF.delay_ms(failures));
    let function = store.fail_runner(runner, reason, retry_at, now)?;
    if function.failures >= MAX_START_FAILURES {
        store.fail_queued_calls(
            function.id,
            &format!("no sandbox of the function starts: {reason}"),
            now,
        )?;
    }
    Ok(())
}
