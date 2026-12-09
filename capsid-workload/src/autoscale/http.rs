use std::cmp::Ordering;

use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{
    autoscale::{Control, Demand, Direction, HttpDemand, Policy, Progress, Source},
    publication::SAMPLE_MAX_AGE_MS,
    time::BootTime,
    workload::Workload,
};
use capsid_publication as publication;
use capsid_store::ControllerStore;

use crate::autoscale::{Blocked, ready_targets, step, waiting};

pub(crate) fn observe(
    root: &StateRoot,
    store: &ControllerStore,
    workload: &Workload,
    control: &mut Control,
    floor: BootTime,
    boot: &BootTime,
) -> Result<Option<u16>, Blocked> {
    let targets = ready_targets(store, workload)?;
    if workload.desired_replicas == 0 && !store.list_workload_instances(workload.id)?.is_empty() {
        return Err(waiting(
            "waiting for owned HTTP worker termination and disk cleanup",
        ));
    }

    let sample = publication::connection_sample(root, workload.id, &floor, boot)?;
    if sample.targets.len() != targets.len()
        || !sample.targets.iter().all(|target| targets.contains(target))
    {
        return Err(waiting(
            "HTTP observation does not cover current ready attempts",
        ));
    }

    let http = sample
        .http
        .ok_or_else(|| waiting("publisher does not supply HTTP accounting"))?;
    if !http.accepting || http.policy_generation != control.generation {
        return Err(waiting(
            "publisher has not acknowledged the current HTTP policy",
        ));
    }

    let active = http
        .active
        .values()
        .try_fold(0u32, |sum, count| sum.checked_add(*count))
        .ok_or_else(|| Error::internal("HTTP activity count overflow"))?;
    let demand = HttpDemand {
        publisher: sample.process,
        route_generation: sample.route_generation,
        policy_generation: http.policy_generation,
        collected_at: sample.collected_at,
        waiting: http.waiting,
        active,
    };
    if demand_changed(control.demand.as_ref(), &demand) {
        control.window = None;
    }

    let Source::Http {
        concurrency_per_replica,
    } = control.policy.source
    else {
        return Err(Error::internal("HTTP policy changed").into());
    };
    let needed = (u64::from(demand.waiting) + u64::from(demand.active))
        .div_ceil(u64::from(concurrency_per_replica));
    let required = needed.clamp(
        u64::from(control.policy.min_replicas),
        u64::from(control.policy.max_replicas),
    );
    let collected_at = demand.collected_at.clone();
    control.demand = Some(Demand::Http(demand));
    let direction = match required.cmp(&u64::from(workload.desired_replicas)) {
        Ordering::Greater => Direction::Up,
        Ordering::Less => Direction::Down,
        Ordering::Equal => {
            control.window = None;
            control.progress = settled(needed, &control.policy);
            return Ok(None);
        }
    };
    Ok(step(
        control,
        workload.desired_replicas,
        direction,
        &collected_at,
        boot,
    ))
}

fn demand_changed(old: Option<&Demand>, demand: &HttpDemand) -> bool {
    let Some(Demand::Http(old)) = old else {
        return true;
    };
    old.publisher != demand.publisher
        || old.route_generation != demand.route_generation
        || old.policy_generation != demand.policy_generation
        || old.collected_at.boot_id != demand.collected_at.boot_id
        || demand.collected_at.ms.saturating_sub(old.collected_at.ms) > SAMPLE_MAX_AGE_MS
}

fn settled(needed: u64, policy: &Policy) -> Progress {
    if needed > u64::from(policy.max_replicas) {
        Progress::AtLimit {
            direction: Direction::Up,
        }
    } else if needed < u64::from(policy.min_replicas) {
        Progress::AtLimit {
            direction: Direction::Down,
        }
    } else {
        Progress::Balanced
    }
}

#[cfg(test)]
mod tests {
    use capsid_authority::Authority;
    use capsid_core::{files, testing::Result};
    use capsid_host::StateRoot;
    use capsid_model::{RequestId, Valid, WorkloadId, time::UnixMillis, versions, workload::Spec};

    use super::*;
    use crate::autoscale::Controller;

    #[test]
    fn test_http_activation_requires_current_fresh_policy_samples_and_reuses_pending_launch()
    -> Result {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&Authority::isolated(
            &StateRoot::new(root.path()).controller_db(),
        )?)?;
        let spec: Spec = serde_json::from_value(
            serde_json::json!({"name":"api","kind":"service","image":"fixture","replicas":0,
            "http":{},"published_ports":["8080:80"],"egress":"none",
            "autoscale":{"min_replicas":0,"max_replicas":2,"scale_up_window_ms":1000,"scale_down_window_ms":2000,"cooldown_ms":1000,
                "source":{"kind":"http","concurrency_per_replica":1}}}),
        )?;
        let workload =
            store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
        let policy = store.get_autoscale(workload.id)?.ok_or("missing policy")?;
        let runtime = Controller::new();
        let boot = capsid_host::boot_time()?;
        let directory = StateRoot::new(root.path()).publisher(workload.id);
        files::private_directory(&directory)?;
        capsid_host::atomic_json(
            &directory.route(),
            &serde_json::json!({"version":versions::STATE_RECORD,"generation":1,"targets":[]}),
        )?;
        let mut snapshot = serde_json::json!({"version":versions::STATE_RECORD,"workload":workload.id,"host_boot_id":boot.boot_id,
            "process":capsid_host::process_identity(std::process::id())?,"generation":1,"bound":true,"targets":[],"connections":{},"error":null,
            "metrics":{"version":versions::STATE_RECORD,"collected_at":boot},
            "http":{"limits":capsid_model::publication::Http::default(),"policy_generation":policy.generation+1,"accepting":true,"waiting":4,"active":{},"failures":{}}});
        capsid_host::atomic_json(&directory.status(), &snapshot)?;
        runtime.scale(
            &StateRoot::new(root.path()),
            &mut store,
            policy.clone(),
            UnixMillis::now(),
            &boot,
        )?;
        assert_eq!(store.find_workload("api")?.desired_replicas, 0);
        snapshot["http"]["policy_generation"] = policy.generation.into();
        for elapsed in [1, 1001] {
            if elapsed == 1 {
                snapshot["metrics"]["collected_at"] = serde_json::to_value(boot.after(1))?;
            }
            capsid_host::atomic_json(&directory.status(), &snapshot)?;
            let current = store_policy(&store, workload.id)?;
            runtime.scale(
                &StateRoot::new(root.path()),
                &mut store,
                current,
                UnixMillis::now(),
                &boot.after(elapsed),
            )?;
            assert_eq!(store.find_workload("api")?.desired_replicas, 0);
        }
        snapshot["metrics"]["collected_at"] = serde_json::to_value(boot.after(1002))?;
        capsid_host::atomic_json(&directory.status(), &snapshot)?;
        let current = store_policy(&store, workload.id)?;
        runtime.scale(
            &StateRoot::new(root.path()),
            &mut store,
            current,
            UnixMillis::now(),
            &boot.after(1002),
        )?;
        let accepted = store.find_workload("api")?;
        assert_eq!(accepted.desired_replicas, 1);
        let launch = accepted.replicas[0].run_request;
        let decision = store_policy(&store, workload.id)?
            .last_decision
            .ok_or("missing decision")?;
        assert_eq!(decision.reason, "HTTP activation from zero");
        drop(store);
        let mut store = ControllerStore::open(&Authority::isolated(
            &StateRoot::new(root.path()).controller_db(),
        )?)?;
        let restarted = Controller::new();
        for elapsed in [2002, 3002, 4002] {
            snapshot["metrics"]["collected_at"] = serde_json::to_value(boot.after(elapsed))?;
            capsid_host::atomic_json(&directory.status(), &snapshot)?;
            let current = store_policy(&store, workload.id)?;
            restarted.scale(
                &StateRoot::new(root.path()),
                &mut store,
                current,
                UnixMillis::now(),
                &boot.after(elapsed),
            )?;
            let pending = store.find_workload("api")?;
            assert_eq!(pending.desired_replicas, 1);
            assert_eq!(pending.replicas[0].run_request, launch);
            assert!(store.get_creation(launch)?.is_none());
        }
        assert_eq!(
            store_policy(&store, workload.id)?
                .last_decision
                .ok_or("missing decision")?
                .request_id,
            decision.request_id
        );
        Ok(())
    }

    fn store_policy(store: &ControllerStore, id: WorkloadId) -> Result<Control> {
        store
            .get_autoscale(id)?
            .ok_or_else(|| "missing policy".into())
    }
}
