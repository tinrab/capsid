use std::collections::BTreeSet;

use capsid_artifact::payload;
use capsid_core::units::MINUTE_MS;
use capsid_database::target::Target;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    CallId, FunctionId, Instance, Validate as _,
    function::{
        Answer, AnswersRequest, Call, CallState, MAX_BATCH_BYTES, MAX_SETUP_ERROR_BYTES, NewCall,
        Next, Outcome, Part, PartRequest, Place, Report, RunnerState, StreamPage, StreamRequest,
        SubmitRequest, Submitted, Work,
    },
    time::UnixMillis,
};
use capsid_store::{ControllerStore, Followed, Readable};

use crate::functions::fail;

// How long the other controllers may take to send a file that this one lacks.
const COPY_TIME_MS: u64 = MINUTE_MS;

pub fn submit(
    root: &StateRoot,
    store: &mut ControllerStore,
    target: impl Into<Target<FunctionId>>,
    request: SubmitRequest,
    now: UnixMillis,
) -> Result<Submitted> {
    request.validate()?;
    let calls = request
        .calls
        .into_iter()
        .map(|call| {
            Ok(NewCall {
                id: call.id,
                input: payload::keep(root, call.input)?,
                parameters: call.parameters,
                stream: call.stream,
            })
        })
        .collect::<Result<_>>()?;
    let request = SubmitRequest {
        calls,
        keep_ms: request.keep_ms,
        batch: request.batch,
    };
    Ok(store.submit_calls(target, &request, now)?)
}

// The results that are there by now, as many as fit in one answer.
pub fn answers(
    root: &StateRoot,
    store: &mut ControllerStore,
    function: FunctionId,
    request: &AnswersRequest,
    readable: &Readable,
    now: UnixMillis,
) -> Result<Vec<Answer>> {
    request.validate()?;
    store.forget_calls(function, &request.received, readable)?;
    let mut answers = Vec::new();
    let mut bytes = 0;
    for (id, call) in store.ended_calls(function, &request.calls, readable)? {
        let Some(answer) = answer(root, id, call, now)? else {
            continue;
        };
        bytes += answer
            .outcome
            .as_ref()
            .and_then(Outcome::payload)
            .map_or(0, |payload| payload.data.len());
        if bytes > MAX_BATCH_BYTES && !answers.is_empty() {
            break;
        }

        answers.push(answer);
    }
    Ok(answers)
}

// The next step of a caller that reads a stream.
pub enum Step {
    Page(StreamPage),

    Worker(Place),
}

pub fn follow(
    root: &StateRoot,
    store: &mut ControllerStore,
    function: FunctionId,
    request: &StreamRequest,
    readable: &Readable,
    now: UnixMillis,
) -> Result<Step> {
    request.validate()?;
    let ended = match store.follow_call(function, request, readable, now)? {
        Followed::Running(place) => return Ok(Step::Worker(place)),
        Followed::Waiting => None,
        Followed::Ended(call) => answer(root, request.call, call.map(|call| *call), now)?,
    };
    Ok(Step::Page(StreamPage {
        attempt: request.attempt,
        offset: request.offset,
        data: Vec::new(),
        ended,
    }))
}

fn answer(
    root: &StateRoot,
    id: CallId,
    call: Option<Call>,
    now: UnixMillis,
) -> Result<Option<Answer>> {
    let expired = Answer {
        call: id,
        outcome: None,
        place: None,
    };
    let Some(call) = call else {
        return Ok(Some(expired));
    };
    let CallState::Finished {
        finished_at,
        outcome,
    } = call.state
    else {
        return Ok(Some(expired));
    };
    let mut missing = false;
    let outcome = outcome.try_map(|stored| -> Result<_> {
        let loaded = payload::load(root, &stored)?;
        missing = loaded.is_none();
        Ok(loaded.unwrap_or_default())
    })?;
    let outcome = if !missing {
        outcome
    } else if finished_at.after(COPY_TIME_MS).reached_by(now) {
        Outcome::Failed {
            reason: "the call finished, but its result was lost with the controller that had it"
                .to_owned(),
        }
    } else {
        return Ok(None);
    };
    Ok(Some(Answer {
        call: id,
        outcome: Some(outcome),
        place: call.place,
    }))
}

pub fn next(
    root: &StateRoot,
    store: &mut ControllerStore,
    instance: &Instance,
    holding: &BTreeSet<CallId>,
    output_from: u64,
    now: UnixMillis,
) -> Result<Next> {
    Ok(
        match store.next_call(instance, holding, output_from, now)? {
            Next::Call(work) => {
                if let Some(input) = payload::load(root, &work.input)? {
                    Next::Call(Work {
                        call: work.call,
                        attempt: work.attempt,
                        input,
                        timeout_ms: work.timeout_ms,
                        stream: work.stream,
                    })
                } else {
                    store.return_call(
                        work.call,
                        "its input was on a controller that went away",
                        now,
                    )?;
                    Next::Wait
                }
            }
            Next::Wait => Next::Wait,
            Next::Stop => Next::Stop,
        },
    )
}

pub fn report(
    root: &StateRoot,
    store: &mut ControllerStore,
    instance: &Instance,
    report: Report,
    now: UnixMillis,
) -> Result<()> {
    report.payload.validate()?;
    let report = Report {
        call: report.call,
        verdict: report.verdict,
        payload: payload::keep(root, report.payload)?,
        output_to: report.output_to,
    };
    Ok(store.report_call(instance, &report, now)?)
}

// The runner could not load the function or set it up. `error` is its traceback,
// whose end says the most.
pub fn set_up_failed(
    store: &mut ControllerStore,
    instance: &Instance,
    error: &str,
    now: UnixMillis,
) -> Result<()> {
    let runner = store.runner_of(instance.id)?;
    if runner.state != RunnerState::Starting {
        return Ok(());
    }

    let from = error.ceil_char_boundary(error.len().saturating_sub(MAX_SETUP_ERROR_BYTES));
    fail(
        store,
        &runner,
        &format!("its setup failed: {}", &error[from..]),
        now,
    )
}

pub fn result_part(
    root: &StateRoot,
    store: &ControllerStore,
    function: FunctionId,
    request: &PartRequest,
    readable: &Readable,
) -> Result<Part> {
    let found = store.ended_calls(function, &BTreeSet::from([request.call]), readable)?;
    let state = found
        .into_iter()
        .find_map(|(_, call)| call)
        .map(|call| call.state);
    match &state {
        Some(CallState::Finished { outcome, .. }) if outcome.payload().is_some() => {
            outcome.payload().map_or_else(missing, |stored| {
                payload::load_part(root, stored, request.index)
            })
        }
        _ => missing(),
    }
}

// A part of the input of a call that the sandbox runs.
pub fn input_part(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    request: &PartRequest,
) -> Result<Part> {
    let call = store.held_call(instance.attempt, request.call)?;
    call.input.as_ref().map_or_else(missing, |stored| {
        payload::load_part(root, stored, request.index)
    })
}

fn missing() -> Result<Part> {
    Err(Error::not_found("the call has no such value"))
}
