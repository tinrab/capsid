use std::path::Path;

use capsid_host::StateLayout;
use capsid_model::{
    DesiredState, Instance, ObservedState,
    pool::{Claim, ClaimState, Deadline, End, Member, MemberState, Pool, Selection, State},
    time::Backoff,
    versions,
};
use capsid_store::ControllerStore;

use crate::{controller::Context, workload::updates};
use capsid_attempt::{ProcessState, Snapshot, SupervisorConfig};
use capsid_fault as fault;
use capsid_error::{Error, Result};

pub(crate) const DEADLINE_FILE: &str = "pool-lease.json";

const REPLENISH_BACKOFF: Backoff = Backoff {
    initial_ms: 1_000,
    max_ms: 30_000,
};

// A claim selects a member by the store's observation of its instance, which
// the reconciler records after the supervisor's status file changes.
fn observed_ready(instance: &Instance) -> bool {
    matches!(instance.observed, ObservedState::Running { application_ready, .. }
        if application_ready || instance.spec.process.readiness.is_none())
}

pub(crate) fn ready(root: &Path, instance: &Instance) -> Result<bool> {
    if instance.desired != DesiredState::Running {
        return Ok(false);
    }

    let status = root.attempt(instance.attempt).status();
    let Some(snapshot): Option<Snapshot> = capsid_host::read_json_optional(&status)? else {
        return Ok(false);
    };
    let ProcessState::Running { process } = &snapshot.runtime else {
        return Ok(false);
    };
    Ok(snapshot.schema_version == versions::STATE_RECORD
        && snapshot.attempt == instance.attempt
        && snapshot.host_boot_id == capsid_host::boot_id()?
        && capsid_host::process_is_live(&snapshot.supervisor)?
        && capsid_host::process_is_live(process)?
        && matches!(snapshot.observed, ObservedState::Running { application_ready, .. }
            if application_ready || instance.spec.process.readiness.is_none()))
}

fn arm(root: &Path, claim: &Claim, selection: &Selection) -> Result<()> {
    let directory = root.attempt(selection.attempt);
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
    let path = directory.join(DEADLINE_FILE);
    match capsid_host::read_json_optional::<Deadline>(&path)? {
        Some(old) if old == deadline => Ok(()),
        Some(_) => Err(Error::internal(
            "supervisor already owns another pool lease deadline",
        )),
        None => Ok(capsid_host::atomic_json(&path, &deadline)?),
    }
}

pub(crate) fn commit_claim(
    root: &Path,
    store: &mut ControllerStore,
    claim: Claim,
) -> Result<Claim> {
    if let ClaimState::Reserved { ref selection } = claim.state {
        let now = capsid_host::boot_time()?;
        if selection.deadline.boot_id != now.boot_id || selection.deadline.reached_by(&now) {
            return Ok(store.end_pool_claim(&claim.id.to_string(), End::Expired, None)?);
        }

        let instance = store.find_instance(selection.instance)?;
        if instance.attempt != selection.attempt || !ready(root, &instance)? {
            return Ok(store.end_pool_claim(&claim.id.to_string(), End::Exited, None)?);
        }

        if fault::run_blocked(root, "pool_claim_reserved", claim.request.request_id)? {
            return Ok(claim);
        }

        arm(root, &claim, selection)?;
        return Ok(store.activate_pool_claim(claim.request.request_id)?);
    }
    Ok(claim)
}

pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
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
    let store = &mut *context.store;
    let Some(creation) = store.get_creation(member.run_request)? else {
        if let Some(intent) = store.get_run_intent(member.run_request)? {
            if intent.state
                == (capsid_model::run::State::Pending {
                    stage: capsid_model::run::RunStage::Quota,
                })
            {
                let blocked = store.quota_blocker(intent.project, &intent.run.launch)?;
                let current = store.find_pool(record.id)?;
                if blocked.is_some() && current.blocked != blocked {
                    let mut next = current.clone();
                    next.blocked = blocked;
                    store.observe_pool(&current, &next)?;
                }
            } else if !matches!(intent.state, capsid_model::run::State::Pending { .. }) {
                fail_member(context, record, member)?;
            }
        } else if record.state == State::Active {
            store.begin_pool_member(member)?;
        }
        return Ok(());
    };
    let instance = creation.instance;
    // A starting member becomes ready only once a claim could select it; until
    // then its readiness deadline applies.
    if ready(context.root, &instance)?
        && (member.state == MemberState::Ready || observed_ready(&instance))
    {
        if member.state != MemberState::Ready {
            store.observe_pool_member(member, MemberState::Ready)?;
        }

        let current = store.find_pool(record.id)?;
        if member.state != MemberState::Ready
            && (current.failures != 0 || current.blocked.is_some() || current.retry_at.is_some())
        {
            let mut next = current.clone();
            next.failures = 0;
            next.blocked = None;
            next.retry_at = None;
            store.observe_pool(&current, &next)?;
        }
        return Ok(());
    }

    let now = &context.boot;
    if member.ready_deadline.is_none() {
        *member = store.pool_readiness_deadline(member, now.after(record.spec.ready_timeout_ms))?;
    }

    let expired = member
        .ready_deadline
        .as_ref()
        .is_some_and(|deadline| deadline.boot_id != now.boot_id || deadline.reached_by(now));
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
    let (root, now) = (context.root, &context.boot);
    let store = &mut *context.store;
    let target = claim.id.to_string();
    match claim.state.clone() {
        ClaimState::Waiting { .. } | ClaimState::Reserved { .. }
            if record.state != State::Active =>
        {
            store.end_pool_claim(&target, End::Unavailable, None)?;
        }
        ClaimState::Waiting { .. } => {
            let assigned = store.assign_pool_claim(claim.request.request_id, now, context.wall)?;
            commit_claim(root, store, assigned)?;
        }
        ClaimState::Reserved { .. } => {
            commit_claim(root, store, claim)?;
        }
        ClaimState::Active { selection } => {
            let current = store.find_instance(selection.instance)?;
            let reason = if record.state == State::Removing && record.force {
                Some(End::Removed)
            } else if current.attempt != selection.attempt
                || matches!(current.observed, ObservedState::Unknown { .. })
            {
                Some(End::Uncertain)
            } else if selection.deadline.boot_id != now.boot_id
                || selection.deadline.reached_by(now)
            {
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
                store.end_pool_claim(&target, reason, None)?;
            }
        }
        ClaimState::Retiring { .. } => {
            store.finish_pool_claim_if_removed(claim.request.request_id)?;
        }
        ClaimState::Ended { .. } => {}
    }
    Ok(())
}

fn finish(context: &mut Context<'_>, record: &Pool) -> Result<()> {
    let store = &mut *context.store;
    let current = store.find_pool(record.id)?;
    if current.state == State::Removing
        && store
            .list_pool_members(record.id)?
            .iter()
            .all(|member| member.state == MemberState::Removed)
    {
        let mut next = current.clone();
        next.state = State::Removed;
        next.blocked = None;
        store.observe_pool(&current, &next)?;
    } else if current.state == State::Active {
        store.allocate_pool_member(record.id, &context.boot)?;
    }
    Ok(())
}

fn fail_member(context: &mut Context<'_>, record: &Pool, member: &Member) -> Result<()> {
    let store = &mut *context.store;
    store.observe_pool_member(member, MemberState::Retiring)?;
    let current = store.find_pool(record.id)?;
    let mut next = current.clone();
    next.failures = next.failures.saturating_add(1);
    let delay = REPLENISH_BACKOFF.delay_ms(next.failures.saturating_add(1));
    next.retry_at = Some(context.boot.after(delay));
    next.blocked = Some(
        if next.failures >= 5 {
            "replenishment stopped after five failures; resume to retry"
        } else {
            "member launch or readiness failed; replenishment backing off"
        }
        .into(),
    );
    store.observe_pool(&current, &next)?;
    Ok(())
}
