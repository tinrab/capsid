use std::collections::BTreeSet;

use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_error::Result;
use capsid_fault as fault;
use capsid_model::{
    NodeId, ObservedState,
    pool::{
        Claim, ClaimState, End, MAX_REPLENISH_FAILURES, MAX_STARTING, Member, MemberState, Pool,
        State,
    },
    run::State as RunState,
    time::RetryPolicy,
};

use crate::updates;

const REPLENISH_BACKOFF: RetryPolicy = RetryPolicy {
    initial_ms: 1_000,
    max_ms: 30_000,
};

// The workers that can answer for their members now.
pub fn online(context: &Context<'_>) -> Result<BTreeSet<NodeId>> {
    match placement_candidates(context.root, context.store) {
        Ok(candidates) => Ok(candidates
            .into_iter()
            .map(|candidate| candidate.node)
            .collect()),
        Err(error) if error.is_busy() => Ok(BTreeSet::new()),
        Err(error) => Err(error),
    }
}

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for record in context.store.list_pools()? {
        if record.state == State::Removed {
            continue;
        }

        let advanced = advance(context, &record);
        context.failures.isolate("pool", record.id, advanced)?;
    }
    Ok(())
}

fn advance(context: &mut Context<'_>, record: &Pool) -> Result<()> {
    context.store.trim_pool(record.id)?;
    poll_members(context, record)?;
    poll_claims(context, record)?;
    finish(context, record)
}

fn poll_members(context: &mut Context<'_>, record: &Pool) -> Result<()> {
    for member in context.store.list_pool_members(record.id)? {
        match member.state {
            MemberState::Starting | MemberState::Ready => poll_member(context, record, member)?,
            MemberState::Retiring => {
                if fault::blocked(context.root, "pool_cleanup", member.run_request)? {
                    continue;
                }
                if updates::remove_launch(
                    context,
                    member.run_request,
                    member.stop_request,
                    member.remove_request,
                )? {
                    context
                        .store
                        .observe_pool_member(&member, MemberState::Removed)?;
                }
            }
            MemberState::Assigned { .. } | MemberState::Removed => {}
        }
    }
    Ok(())
}

fn poll_member(context: &mut Context<'_>, record: &Pool, mut member: Member) -> Result<()> {
    let Some(creation) = context.store.get_creation(member.run_request)? else {
        match context.store.get_run_intent(member.run_request)? {
            // One that waits for room or quota keeps its place in the queue.
            Some(intent) if matches!(intent.state, RunState::Pending { .. }) => {}
            Some(_) => fail_member(context, record, &member)?,
            None if record.state == State::Active => begin(context, &member)?,
            None => {}
        }
        return Ok(());
    };
    let instance = creation.instance;
    if instance.serves_traffic() {
        if member.state == MemberState::Ready {
            return Ok(());
        }

        context
            .store
            .observe_pool_member(&member, MemberState::Ready)?;
        let current = context.store.find_pool(record.id)?;
        if current.failures != 0 || current.blocked.is_some() || current.retry_at.is_some() {
            let mut next = current.clone();
            next.failures = 0;
            next.blocked = None;
            next.retry_at = None;
            context.store.observe_pool(&current, &next, context.wall)?;
        }
        return Ok(());
    }

    if member.ready_deadline_at.is_none() {
        let deadline = context.wall.after(record.spec.ready_timeout_ms);
        member = context.store.pool_readiness_deadline(&member, deadline)?;
    }

    let expired = member
        .ready_deadline_at
        .as_ref()
        .is_some_and(|deadline| deadline.reached_by(context.wall));
    if expired
        || member.state == MemberState::Ready
        || !matches!(
            instance.observed,
            ObservedState::Pending { .. } | ObservedState::Running { .. }
        )
    {
        fail_member(context, record, &member)?;
    }
    Ok(())
}

fn begin(context: &mut Context<'_>, member: &Member) -> Result<()> {
    match context.store.begin_pool_member(member, context.wall) {
        // The queue of runs has room again soon.
        Err(error) if error.is_busy() => Ok(()),
        begun => Ok(begun?),
    }
}

fn poll_claims(context: &mut Context<'_>, record: &Pool) -> Result<()> {
    let claims = context.store.list_pool_claims(record.id)?;
    let online = if claims
        .iter()
        .any(|claim| claim.state == ClaimState::Waiting)
    {
        online(context)?
    } else {
        BTreeSet::new()
    };
    for claim in claims {
        poll_claim(context, record, &claim, &online)?;
    }
    Ok(())
}

fn poll_claim(
    context: &mut Context<'_>,
    record: &Pool,
    claim: &Claim,
    online: &BTreeSet<NodeId>,
) -> Result<()> {
    let request = claim.request.request_id;
    let returning = context.store.commits().workers_returning();
    match &claim.state {
        ClaimState::Waiting | ClaimState::Reserved { .. } if record.state != State::Active => {
            context
                .store
                .end_pool_claim(request, End::Unavailable, None)?;
        }
        ClaimState::Waiting => {
            // The caller of a claim that an earlier leader took gets the time that
            // the workers need to come back.
            if !(returning && online.is_empty()) {
                context
                    .store
                    .assign_pool_claim(request, online, context.wall)?;
            }
        }
        ClaimState::Reserved { selection, .. } => {
            if !returning || context.store.worker_gone(selection.instance)? {
                context
                    .store
                    .abandon_pool_reservation(request, context.wall)?;
            }
        }
        ClaimState::Active {
            selection,
            expires_at,
            renewal,
        } => {
            let current = context.store.find_instance(selection.instance)?;
            let reason = if record.state == State::Removing && record.force {
                Some(End::Removed)
            } else if current.attempt != selection.attempt
                || matches!(current.observed, ObservedState::Unknown { .. })
                || context.store.worker_gone(selection.instance)?
            {
                Some(End::Uncertain)
            } else if expires_at.reached_by(context.wall) && *renewal == claim.renewal {
                Some(End::Expired)
            } else {
                (current.observed.ended() || current.observed == ObservedState::Removed)
                    .then_some(End::Exited)
            };
            if let Some(reason) = reason {
                context.store.end_pool_claim(request, reason, None)?;
            }
        }
        ClaimState::Retiring { .. } => {
            context.store.finish_pool_claim_if_removed(request)?;
        }
        ClaimState::Ended { .. } => {}
    }
    Ok(())
}

fn finish(context: &mut Context<'_>, record: &Pool) -> Result<()> {
    let current = context.store.find_pool(record.id)?;
    if current.state == State::Removing
        && context
            .store
            .list_pool_members(record.id)?
            .iter()
            .all(|member| member.state == MemberState::Removed)
    {
        let mut next = current.clone();
        next.state = State::Removed;
        next.blocked = None;
        context.store.observe_pool(&current, &next, context.wall)?;
    } else if current.state == State::Active {
        for _ in 0..MAX_STARTING {
            if context
                .store
                .allocate_pool_member(record.id, context.wall)?
                .is_none()
            {
                break;
            }
        }
    }
    Ok(())
}

fn fail_member(context: &mut Context<'_>, record: &Pool, member: &Member) -> Result<()> {
    context
        .store
        .observe_pool_member(member, MemberState::Retiring)?;
    let current = context.store.find_pool(record.id)?;
    let mut next = current.clone();
    next.failures = next.failures.saturating_add(1);
    let delay = REPLENISH_BACKOFF.delay_ms(next.failures);
    next.retry_at = Some(context.wall.after(delay));
    next.blocked = Some(if next.failures >= MAX_REPLENISH_FAILURES {
        format!("replenishment stopped after {MAX_REPLENISH_FAILURES} failures; resume to retry")
    } else {
        "member launch or readiness failed; replenishment backing off".to_owned()
    });
    context.store.observe_pool(&current, &next, context.wall)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_controller::testing;
    use capsid_core::testing::Result;
    use capsid_host::StateRoot;
    use capsid_model::{RequestId, Valid, pool::DeployRequest, time::UnixMillis};
    use capsid_store::testing::{image_id, spec};

    use super::*;

    #[test]
    fn test_the_first_failure_of_a_member_waits_the_initial_delay() -> Result {
        let temporary = tempfile::tempdir()?;
        let root = StateRoot::new(temporary.path().join("node"));
        let mut core = testing::core(&root)?;
        let request = DeployRequest {
            request_id: RequestId::new(),
            spec: serde_json::from_value(serde_json::json!({
                "name": "agents", "image": "python",
                "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
            }))?,
            recreate: false,
        };
        let pool = core.store.deploy_pool(
            Valid::create(request)?,
            image_id('c'),
            spec("agents"),
            UnixMillis::now(),
        )?;
        for _ in 0..2 {
            poll(&mut core.context()?)?;
        }

        for member in core.store.list_pool_members(pool.id)? {
            core.store
                .cancel_run(member.run_request, UnixMillis::now())?;
        }

        let mut context = core.context()?;
        poll(&mut context)?;
        let failed = context.store.find_pool(pool.id)?;
        assert_eq!(failed.failures, 1);
        assert_eq!(
            failed.retry_at,
            Some(context.wall.after(REPLENISH_BACKOFF.initial_ms))
        );
        Ok(())
    }
}
