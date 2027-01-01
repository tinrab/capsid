use capsid_artifact::payload;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    CallId, FunctionId, Instance, Validate as _,
    function::{
        Payload, Receipt, ReceiveRequest, SendRequest, SleepRequest, Slept, StepName, Stored,
        check_step_value,
    },
    time::UnixMillis,
};
use capsid_store::{ControllerStore, Readable};

// A value whose file this controller doesn't have yet comes once the others
// copied it.
fn load(root: &StateRoot, stored: &Stored) -> Result<Payload> {
    payload::load(root, stored)?
        .ok_or_else(|| Error::busy("this controller doesn't have the recorded value yet"))
}

pub fn step(
    root: &StateRoot,
    store: &ControllerStore,
    instance: &Instance,
    call: CallId,
    name: &StepName,
) -> Result<Option<Payload>> {
    store
        .call_step(instance, call, name)?
        .map(|stored| load(root, &stored))
        .transpose()
}

pub fn record_step(
    root: &StateRoot,
    store: &mut ControllerStore,
    instance: &Instance,
    call: CallId,
    name: &StepName,
    value: Payload,
) -> Result<()> {
    check_step_value(&value)?;
    let value = payload::keep(root, value)?;
    Ok(store.record_step(instance, call, name, value)?)
}

pub fn sleep(
    store: &mut ControllerStore,
    instance: &Instance,
    call: CallId,
    name: &StepName,
    request: &SleepRequest,
    now: UnixMillis,
) -> Result<Slept> {
    request.validate()?;
    Ok(store.sleep_step(instance, call, name, request.ms, now)?)
}

pub fn receive(
    root: &StateRoot,
    store: &mut ControllerStore,
    instance: &Instance,
    call: CallId,
    name: &StepName,
    request: &ReceiveRequest,
    now: UnixMillis,
) -> Result<Receipt> {
    request.validate()?;
    Ok(
        match store.receive_step(instance, call, name, request.timeout_ms, now)? {
            Receipt::Message { value } => Receipt::Message {
                value: load(root, &value)?,
            },
            Receipt::TimedOut => Receipt::TimedOut,
            Receipt::Waiting { until } => Receipt::Waiting { until },
        },
    )
}

pub fn send(
    root: &StateRoot,
    store: &mut ControllerStore,
    function: FunctionId,
    request: SendRequest,
    readable: &Readable,
    now: UnixMillis,
) -> Result<()> {
    request.validate()?;
    let request = SendRequest {
        call: request.call,
        name: request.name,
        value: payload::keep(root, request.value)?,
    };
    Ok(store.send_message(function, &request, readable, now)?)
}
