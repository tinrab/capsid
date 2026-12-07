use capsid_attempt::{ProcessState, Snapshot, SupervisorConfig};
use capsid_controller::Context;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateLayout;
use capsid_model::{
    DesiredState, Instance, ObservedState,
    pool::{
        Claim, ClaimState, Deadline, End, MAX_REPLENISH_FAILURES, Member, MemberState, Pool,
        Selection, State,
    },
    run::{RunStage, State as RunState},
    time::Backoff,
    versions,
};

use crate::updates;

const REPLENISH_BACKOFF: Backoff = Backoff {
    initial_ms: 1_000,
    max_ms: 30_000,
};

// A member is ready once its supervisor reports the application running and
// ready in this boot; a claim then selects it by the store's observation.
pub fn ready(context: &Context<'_>, instance: &Instance) -> Result<bool> {
    if instance.desired != DesiredState::Running {
        return Ok(false);
    }

    let status = context.root.attempt(instance.attempt).status();
    let Some(snapshot): Option<Snapshot> = capsid_host::read_json_optional(&status)? else {
        return Ok(false);
    };
    let ProcessState::Running { process } = &snapshot.runtime else {
        return Ok(false);
    };
    Ok(snapshot.schema_version == versions::STATE_RECORD
        && snapshot.attempt == instance.attempt
        && snapshot.host_boot_id == context.boot.boot_id
        && capsid_host::process_is_live(&snapshot.supervisor)?
        && capsid_host::process_is_live(process)?
        && snapshot
            .observed
            .serves_traffic(instance.spec.process.readiness.is_some()))
}

fn arm(context: &Context<'_>, claim: &Claim, selection: &Selection) -> Result<()> {
    let directory = context.root.attempt(selection.attempt);
    let config: SupervisorConfig = capsid_host::read_json(&directory.supervisor())?;
    if config.attempt != selection.attempt || config.instance != selection.instance {
        return Err(Error::internal(
            "pool deadline owner does not match supervisor",
        ));
    }

    let deadline = Deadline {
        version: versions::STATE_RECORD,
        lease: claim.id,
        selection: selection.clone(),
    };
    let path = directory.pool_deadline();
    match capsid_host::read_json_optional::<Deadline>(&path)? {
        Some(old) if old == deadline => Ok(()),
        Some(_) => Err(Error::internal(
            "supervisor already owns another pool lease deadline",
        )),
        None => Ok(capsid_host::atomic_json(&path, &deadline)?),
    }
}

pub fn commit_claim(context: &mut Context<'_>, claim: Claim) -> Result<Claim> {
    let ClaimState::Reserved { ref selection } = claim.state else {
        return Ok(claim);
    };
    let request = claim.request.request_id;
    if selection.deadline.expired_by(&context.boot) {
        return Ok(context.store.end_pool_claim(request, End::Expired, None)?);
    }

    let instance = context.store.find_instance(selection.instance)?;
    if instance.attempt != selection.attempt || !ready(context, &instance)? {
        return Ok(context.store.end_pool_claim(request, End::Exited, None)?);
    }

    if fault::run_blocked(context.root, "pool_claim_reserved", request)? {
        return Ok(claim);
    }

    arm(context, &claim, selection)?;
    Ok(context.store.activate_pool_claim(request)?)
}

pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for record in context
        .store
        .list_pools()?
        .into_iter()
        .filter(|record| record.state != State::Removed)
    {
        poll_members(context, &record)?;
        for claim in context.store.list_pool_claims(record.id)? {
            poll_claim(context, &record, claim)?;
        }

        finish(context, &record)?;
    }
    Ok(())
}

fn poll_members(context: &mut Context<'_>, record: &Pool) -> Result<()> {
    let mut owned = context.store.list_pool_members(record.id)?;
    let mut available = owned
        .iter()
        .filter(|member| matches!(member.state, MemberState::Ready | MemberState::Starting))
        .count();
    let mut total = owned
        .iter()
        .filter(|member| member.state != MemberState::Removed)
        .count();
    for member in owned.iter_mut().rev() {
        let unclaimed = matches!(member.state, MemberState::Ready | MemberState::Starting);
        let surplus = available > usize::from(record.spec.ready)
            || total > usize::from(record.spec.max_total)
            || (record.state == State::Paused && member.state == MemberState::Starting);
        if unclaimed && (record.state == State::Removing || surplus) {
            context
                .store
                .observe_pool_member(member, MemberState::Retiring)?;
            member.state = MemberState::Retiring;
            available = available.saturating_sub(1);
            total = total.saturating_sub(1);
        }
        match member.state {
            MemberState::Starting | MemberState::Ready => poll_member(context, record, member)?,
            MemberState::Retiring => {
                if fault::run_blocked(context.root, "pool_cleanup", member.run_request)? {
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
                        .observe_pool_member(member, MemberState::Removed)?;
                }
            }
            MemberState::Assigned { .. } | MemberState::Removed => {}
        }
    }
    Ok(())
}

fn poll_member(context: &mut Context<'_>, record: &Pool, member: &mut Member) -> Result<()> {
    let Some(creation) = context.store.get_creation(member.run_request)? else {
        if let Some(intent) = context.store.get_run_intent(member.run_request)? {
            if matches!(
                intent.state,
                RunState::Pending {
                    stage: RunStage::Quota,
                    ..
                }
            ) {
                let blocked = context
                    .store
                    .quota_blocker(intent.project, &intent.run.launch)?;
                let current = context.store.find_pool(record.id)?;
                if blocked.is_some() && current.blocked != blocked {
                    let mut next = current.clone();
                    next.blocked = blocked;
                    context.store.observe_pool(&current, &next)?;
                }
            } else if !matches!(intent.state, RunState::Pending { .. }) {
                fail_member(context, record, member)?;
            }
        } else if record.state == State::Active {
            context.store.begin_pool_member(member)?;
        }
        return Ok(());
    };
    let instance = creation.instance;
    // A starting member becomes ready only once a claim could select it; until
    // then its readiness deadline applies.
    if ready(context, &instance)?
        && (member.state == MemberState::Ready || instance.observed_ready())
    {
        if member.state != MemberState::Ready {
            context
                .store
                .observe_pool_member(member, MemberState::Ready)?;
        }

        let current = context.store.find_pool(record.id)?;
        if member.state != MemberState::Ready
            && (current.failures != 0 || current.blocked.is_some() || current.retry_at.is_some())
        {
            let mut next = current.clone();
            next.failures = 0;
            next.blocked = None;
            next.retry_at = None;
            context.store.observe_pool(&current, &next)?;
        }
        return Ok(());
    }

    if member.ready_deadline.is_none() {
        let deadline = context.boot.after(record.spec.ready_timeout_ms);
        *member = context.store.pool_readiness_deadline(member, deadline)?;
    }

    let expired = member
        .ready_deadline
        .as_ref()
        .is_some_and(|deadline| deadline.expired_by(&context.boot));
    if expired
        || member.state == MemberState::Ready
        || !matches!(
            instance.observed,
            ObservedState::Pending { .. } | ObservedState::Running { .. }
        )
    {
        fail_member(context, record, member)?;
    }
    Ok(())
}

fn poll_claim(context: &mut Context<'_>, record: &Pool, claim: Claim) -> Result<()> {
    let request = claim.request.request_id;
    match claim.state.clone() {
        ClaimState::Waiting { .. } | ClaimState::Reserved { .. }
            if record.state != State::Active =>
        {
            context
                .store
                .end_pool_claim(request, End::Unavailable, None)?;
        }
        ClaimState::Waiting { .. } => {
            let assigned = context
                .store
                .assign_pool_claim(request, &context.boot, context.wall)?;
            commit_claim(context, assigned)?;
        }
        ClaimState::Reserved { .. } => {
            commit_claim(context, claim)?;
        }
        ClaimState::Active { selection } => {
            let current = context.store.find_instance(selection.instance)?;
            let reason = if record.state == State::Removing && record.force {
                Some(End::Removed)
            } else if current.attempt != selection.attempt
                || matches!(current.observed, ObservedState::Unknown { .. })
            {
                Some(End::Uncertain)
            } else if selection.deadline.expired_by(&context.boot) {
                Some(End::Expired)
            } else {
                matches!(
                    current.observed,
                    ObservedState::Stopped { .. }
                        | ObservedState::Failed { .. }
                        | ObservedState::Removed
                )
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
        context.store.observe_pool(&current, &next)?;
    } else if current.state == State::Active {
        context
            .store
            .allocate_pool_member(record.id, &context.boot)?;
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
    let delay = REPLENISH_BACKOFF.delay_ms(next.failures.saturating_add(1));
    next.retry_at = Some(context.boot.after(delay));
    next.blocked = Some(if next.failures >= MAX_REPLENISH_FAILURES {
        format!("replenishment stopped after {MAX_REPLENISH_FAILURES} failures; resume to retry")
    } else {
        "member launch or readiness failed; replenishment backing off".to_owned()
    });
    context.store.observe_pool(&current, &next)?;
    Ok(())
}
