use std::{collections::BTreeMap, time::Instant};

use capsid_database::{Result, records};
use capsid_model::{
    Instance, InstanceId, ObservedState, ProjectId,
    placement::Kind,
    time::UnixMillis,
    top::{Calls, Gpus, Group, Held},
};

use crate::{
    controller::{ControllerStore, job_groups, workloads},
    scope::in_scope,
};

// The sandboxes that hold room on a worker, each with what it belongs to.
const LIST_RESIDENTS: &str = concat!(
    "
    SELECT i.record,
        CASE
            WHEN w.id IS NOT NULL THEN iif(w.job IS NULL, 'service', 'job')
            WHEN p.id IS NOT NULL THEN 'pool'
            WHEN f.id IS NOT NULL THEN 'function'
            ELSE 'run'
        END,
        COALESCE(
            json_extract(g.record, '$.spec.name'), json_extract(w.record, '$.name'),
            json_extract(p.record, '$.name'), json_extract(f.record, '$.name'), i.name
        )
    FROM instances i
    LEFT JOIN workload_launches l ON l.request = i.creation_request
    LEFT JOIN workloads w ON w.id = l.workload
    LEFT JOIN job_groups g ON g.id = json_extract(i.record, '$.job_group')
    LEFT JOIN pool_members m ON m.request = i.creation_request
    LEFT JOIN sandbox_pools p ON p.id = m.pool
    LEFT JOIN function_runners r ON r.request = i.creation_request
    LEFT JOIN functions f ON f.id = r.function
    WHERE i.name IS NOT NULL AND i.state IN ('pending', 'running')
        AND (",
    in_scope!("i.project", "?1"),
    ")"
);

type Key = (ProjectId, &'static str, String);

#[derive(Default)]
struct Groups(BTreeMap<Key, Group>);

impl Groups {
    fn of(&mut self, project: ProjectId, kind: Kind, name: String) -> &mut Group {
        self.0
            .entry((project, kind.as_str(), name.clone()))
            .or_insert_with(|| Group {
                project,
                kind,
                name,
                waiting: 0,
                calls: None,
                workers: BTreeMap::new(),
                offline: 0,
            })
    }
}

impl ControllerStore {
    // Everything that has a sandbox, waits for one, or has calls to answer.
    pub fn resident_groups(
        &self,
        gpus: &BTreeMap<InstanceId, Gpus>,
        now: UnixMillis,
        instant: Instant,
    ) -> Result<Vec<Group>> {
        let mut groups = Groups::default();
        let residents = records::rows(
            &self.connection,
            LIST_RESIDENTS,
            [self.scope.glob()],
            |row| -> rusqlite::Result<(String, Kind, String)> {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            },
        )?;
        let commits = self.commits();
        for (record, kind, name) in residents {
            let instance: Instance = records::decode(&record)?;
            let running = matches!(instance.observed, ObservedState::Running { .. });
            let resources = &instance.spec.resources;
            let held = Held {
                starting: usize::from(!running),
                running: usize::from(running),
                stalled: usize::from(instance.stalled_since.is_some()),
                vcpus: resources.vcpus.into(),
                memory_mib: resources.memory_mib.into(),
                memory_reserved_mib: resources.reserved_memory_mib().into(),
                used: commits
                    .loads()
                    .usage(instance.worker, instance.attempt, instant)
                    .unwrap_or_default(),
                gpus: gpus.get(&instance.id).copied().unwrap_or_default(),
            };
            groups
                .of(instance.project, kind, name)
                .workers
                .entry(instance.worker)
                .or_default()
                .add(&held);
        }

        for waiting in self.pending(now)? {
            let name = if waiting.kind == Kind::Job
                && let Some(workload) =
                    workloads::get_launched(&self.connection, waiting.request_id)?
                && let Some(member) = job_groups::membership(&self.connection, workload.id)?
            {
                job_groups::find(&self.connection, member.group)?
                    .spec
                    .name
                    .to_string()
            } else {
                waiting.name
            };

            groups.of(waiting.project, waiting.kind, name).waiting += 1;
        }

        for summary in self.summarize_functions()? {
            let function = summary.function;
            let key = (
                function.project,
                Kind::Function.as_str(),
                function.name.to_string(),
            );
            let calls = Calls {
                queued: summary.counts.queued,
                running: summary.counts.running,
            };
            if calls != Calls::default() || groups.0.contains_key(&key) {
                groups.of(key.0, Kind::Function, key.2).calls = Some(calls);
            }
        }
        Ok(groups.0.into_values().collect())
    }
}
