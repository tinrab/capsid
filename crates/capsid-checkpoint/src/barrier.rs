use std::time::Duration;

use capsid_attempt::SupervisorConfig;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_protocol::{
    CheckpointId, GuestAction, GuestResult,
    checkpoint::{Action, Phase, Status},
};
use capsid_runtime::{Channel, label, was_cut};

use crate::gate::Gate;

const BARRIER_TIMEOUT: Duration = Duration::from_mins(2);

// How soon a guest that cut a request is asked again.
const CUT_INTERVAL: Duration = Duration::from_millis(50);

// Has the guest stop its applications at the barrier of `checkpoint`, as
// `prepare` says.
pub(crate) fn begin(
    root: &StateRoot,
    config: &SupervisorConfig,
    checkpoint: CheckpointId,
    prepare: Action,
    gate: &Gate,
) -> Result<Status> {
    let status = guest(
        config,
        &Channel::of(root, &config.launch()),
        &prepare,
        BARRIER_TIMEOUT,
        gate,
    )?;
    if status.phase != Phase::Quiesced
        || status.checkpoint != checkpoint
        || status.source_attempt != config.attempt
    {
        return Err(Error::invalid(
            "guest did not confirm this checkpoint barrier",
        ));
    }
    Ok(status)
}

// Asks the guest to let its applications run on. It may just run on from what
// was saved, and cut this connection too, so such a request is made again.
pub(crate) fn end(
    root: &StateRoot,
    config: &SupervisorConfig,
    action: &Action,
    gate: &Gate,
) -> Result<()> {
    let channel = Channel::of(root, &config.launch());
    let ended = capsid_core::poll_until(BARRIER_TIMEOUT, CUT_INTERVAL, || {
        match guest(config, &channel, action, BARRIER_TIMEOUT, gate) {
            Err(Error::Io(error)) if was_cut(&error) => Ok(None),
            answered => answered.map(Some),
        }
    })?;
    if ended.is_none_or(|status| status.phase != Phase::Running) {
        return Err(Error::invalid(
            "guest did not confirm the release of its checkpoint barrier",
        ));
    }
    Ok(())
}

// Asks the guest for a step of its barrier. One that has no lease answers once
// it has one again, and takes the same step twice for one.
pub(crate) fn guest(
    config: &SupervisorConfig,
    channel: &Channel,
    action: &Action,
    timeout: Duration,
    gate: &Gate,
) -> Result<Status> {
    loop {
        let followed = gate.wait();
        match ask(config, channel, action.clone(), timeout) {
            Err(_) if followed && gate.lapsed() => {}
            answered => return answered,
        }
    }
}

fn ask(
    config: &SupervisorConfig,
    channel: &Channel,
    action: Action,
    timeout: Duration,
) -> Result<Status> {
    match channel.request_timeout(
        config.attempt,
        label::CHECKPOINT_BARRIER,
        GuestAction::Checkpoint {
            version: capsid_protocol::VERSION,
            action,
        },
        timeout,
    )? {
        GuestResult::Checkpoint { status }
            if status.version == capsid_protocol::VERSION && status.attempt == config.attempt =>
        {
            Ok(status)
        }
        _ => Err(Error::unexpected_reply("the guest agent")),
    }
}
