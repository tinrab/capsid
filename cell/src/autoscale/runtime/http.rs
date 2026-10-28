//! HTTP observations use publisher ownership and ordinary fenced service draining.

use std::io;
use std::path::Path;

use crate::autoscale::{Control, Demand, Direction, HttpDemand, Progress, Source};
use crate::restart::BootTime;
use crate::store::ControllerStore;
use crate::workload::Workload;

pub(super) fn observe(
    root: &Path,
    store: &ControllerStore,
    workload: &Workload,
    control: &mut Control,
    floor: BootTime,
    now: &BootTime,
) -> io::Result<Option<u16>> {
    let targets = super::ready_targets(store, workload)?;
    if workload.desired_replicas == 0
        && !store
            .workload_instances(workload.id)
            .map_err(io::Error::other)?
            .is_empty()
    {
        return Err(io::Error::other(
            "waiting for owned HTTP worker termination and disk cleanup",
        ));
    }
    let sample = crate::publication::connection_sample(root, workload.id, &floor, now)?;
    if sample.targets.len() != targets.len()
        || !sample.targets.iter().all(|target| targets.contains(target))
    {
        return Err(io::Error::other(
            "HTTP observation does not cover current ready attempts",
        ));
    }
    let http = sample
        .http
        .ok_or_else(|| io::Error::other("publisher does not supply HTTP accounting"))?;
    if !http.accepting || http.policy_generation != control.generation {
        return Err(io::Error::other(
            "publisher has not acknowledged the current HTTP policy",
        ));
    }
    let active = http
        .active
        .values()
        .try_fold(0u32, |sum, count| sum.checked_add(*count))
        .ok_or_else(|| io::Error::other("HTTP activity count overflow"))?;
    let demand = HttpDemand {
        publisher: sample.process,
        route_generation: sample.route_generation,
        policy_generation: http.policy_generation,
        collected_at: sample.collected_at,
        waiting: http.waiting,
        active,
    };
    if control.demand.as_ref().is_none_or(|old| match old {
        Demand::Http(old) => {
            old.publisher != demand.publisher
                || old.route_generation != demand.route_generation
                || old.policy_generation != demand.policy_generation
                || old.collected_at.boot_id != demand.collected_at.boot_id
                || demand
                    .collected_at
                    .millis
                    .saturating_sub(old.collected_at.millis)
                    > crate::autoscale::SAMPLE_MAX_AGE_MS
        }
        _ => true,
    }) {
        control.window = None;
    }
    let Source::Http {
        concurrency_per_replica,
    } = control.policy.source
    else {
        return Err(io::Error::other("HTTP policy changed"));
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
        std::cmp::Ordering::Greater => Direction::Up,
        std::cmp::Ordering::Less => Direction::Down,
        std::cmp::Ordering::Equal => {
            control.window = None;
            control.progress = if needed > u64::from(control.policy.max_replicas) {
                Progress::AtLimit {
                    direction: Direction::Up,
                }
            } else if needed < u64::from(control.policy.min_replicas) {
                Progress::AtLimit {
                    direction: Direction::Down,
                }
            } else {
                Progress::Balanced
            };
            return Ok(None);
        }
    };
    Ok(super::step(
        control,
        workload.desired_replicas,
        direction,
        &collected_at,
        now,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::RequestId;
    use crate::workload::Spec;

    #[test]
    fn test_http_activation_requires_current_fresh_policy_samples_and_reuses_pending_launch()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let spec: Spec = serde_json::from_value(
            serde_json::json!({"name":"api","kind":"service","image":"fixture","replicas":0,
            "http":{},"publish":["8080:80"],"egress":"none",
            "autoscale":{"min_replicas":0,"max_replicas":2,"scale_up_window_ms":1000,"scale_down_window_ms":2000,"cooldown_ms":1000,
                "source":{"kind":"http","concurrency_per_replica":1}}}),
        )?;
        let workload = store.deploy_workload(RequestId::new(), spec)?;
        let policy = store.autoscale(workload.id)?.ok_or("missing policy")?;
        let runtime = super::super::Runtime::new();
        let now = crate::host::boot_time()?;
        let directory = root.path().join("publishers").join(workload.id.to_string());
        crate::supervisor::private_directory(&directory)?;
        crate::host::atomic_json(
            &directory.join("route.json"),
            &serde_json::json!({"version":2,"generation":1,"targets":[]}),
        )?;
        let mut snapshot = serde_json::json!({"version":3,"workload":workload.id,"host_boot_id":now.boot_id,
            "process":crate::host::process_identity(std::process::id())?,"generation":1,"bound":true,"targets":[],"connections":{},"error":null,
            "route_set_version":2,"route_fencing_version":1,"ingress_version":1,
            "metrics":{"version":1,"collected_at":now},
            "http":{"limits":crate::workload::Http::default(),"policy_generation":policy.generation+1,"accepting":true,"waiting":4,"active":{},"failures":{}}});
        crate::host::atomic_json(&directory.join("status.json"), &snapshot)?;
        runtime.one(root.path(), &mut store, policy.clone(), &now)?;
        assert_eq!(store.workload("api")?.desired_replicas, 0);
        snapshot["http"]["policy_generation"] = policy.generation.into();
        for elapsed in [1, 1001] {
            if elapsed == 1 {
                snapshot["metrics"]["collected_at"] = serde_json::to_value(now.after(1))?;
            }
            crate::host::atomic_json(&directory.join("status.json"), &snapshot)?;
            let current = store_policy(&store, workload.id)?;
            runtime.one(root.path(), &mut store, current, &now.after(elapsed))?;
            assert_eq!(store.workload("api")?.desired_replicas, 0);
        }
        snapshot["metrics"]["collected_at"] = serde_json::to_value(now.after(1002))?;
        crate::host::atomic_json(&directory.join("status.json"), &snapshot)?;
        let current = store_policy(&store, workload.id)?;
        runtime.one(root.path(), &mut store, current, &now.after(1002))?;
        let accepted = store.workload("api")?;
        assert_eq!(accepted.desired_replicas, 1);
        let launch = accepted.replicas[0].run_request;
        let decision = store_policy(&store, workload.id)?
            .last_decision
            .ok_or("missing decision")?;
        assert_eq!(decision.reason, "HTTP activation from zero");
        drop(store);
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let restarted = super::super::Runtime::new();
        for elapsed in [2002, 3002, 4002] {
            snapshot["metrics"]["collected_at"] = serde_json::to_value(now.after(elapsed))?;
            crate::host::atomic_json(&directory.join("status.json"), &snapshot)?;
            let current = store_policy(&store, workload.id)?;
            restarted.one(root.path(), &mut store, current, &now.after(elapsed))?;
            let pending = store.workload("api")?;
            assert_eq!(pending.desired_replicas, 1);
            assert_eq!(pending.replicas[0].run_request, launch);
            assert!(store.creation(launch)?.is_none());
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

    fn store_policy(
        store: &ControllerStore,
        id: crate::domain::WorkloadId,
    ) -> Result<Control, Box<dyn std::error::Error>> {
        store.autoscale(id)?.ok_or_else(|| "missing policy".into())
    }
}
