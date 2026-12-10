use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use capsid_attempt::{ProcessState, Snapshot};
use capsid_core::{
    IgnoreNotFound as _,
    procfs::{self, Memory, Processes},
    units::{MIB, SECOND_MS},
};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{AttemptId, Instance, ObservedState, Runtime, load::Usage};

// Long enough for a steady number.
const INTERVAL: Duration = Duration::from_secs(5);

// What the running attempts of this worker use of its CPUs and memory.
#[derive(Default)]
pub(crate) struct UsageSampler {
    cpu_times: BTreeMap<AttemptId, Duration>,
    at: Option<Instant>,
}

impl UsageSampler {
    pub(crate) fn due(&self) -> bool {
        self.at.is_none_or(|at| at.elapsed() >= INTERVAL)
    }

    // An attempt has a rate from its second sample on.
    pub(crate) fn sample(
        &mut self,
        root: &StateRoot,
        instances: &[Instance],
    ) -> Result<BTreeMap<AttemptId, Usage>> {
        let now = Instant::now();
        let elapsed = self.at.replace(now).map(|at| now - at);
        let mut running = Vec::new();
        for instance in instances {
            if !matches!(instance.observed, ObservedState::Running { .. }) {
                continue;
            }

            let status: Option<Snapshot> =
                capsid_host::read_json(&root.attempt(instance.attempt).status())
                    .ignore_not_found()?;
            if let Some(ProcessState::Running { process }) = status.map(|status| status.runtime) {
                running.push((instance.attempt, instance.spec.runtime, process));
            }
        }

        if running.is_empty() {
            self.cpu_times.clear();
            return Ok(BTreeMap::new());
        }

        let processes = Processes::read()?;
        let mut usages = BTreeMap::new();
        let mut cpu_times = BTreeMap::new();
        for (attempt, runtime, process) in running {
            // A VM is one process. The others share pages among several.
            let counted = match runtime {
                Runtime::Firecracker => Memory::Resident,
                Runtime::Gvisor | Runtime::Docker | Runtime::Host => Memory::Proportional,
            };
            let Some(tree) = processes.tree(process.pid, process.start_ticks, counted) else {
                continue;
            };
            // Docker's processes belong to other users, but have a group of
            // their own.
            let memory = match runtime {
                Runtime::Docker => procfs::group_memory(process.pid).ok(),
                _ => None,
            };
            let memory = memory.unwrap_or_else(|| tree.memory_bytes());
            let cpu_time = tree.cpu_time();
            cpu_times.insert(attempt, cpu_time);
            if let (Some(before), Some(elapsed)) = (self.cpu_times.get(&attempt), elapsed) {
                let used = cpu_time.saturating_sub(*before).as_millis();
                let cpu_milli = used * u128::from(SECOND_MS) / elapsed.as_millis().max(1);
                usages.insert(
                    attempt,
                    Usage {
                        cpu_milli: u32::try_from(cpu_milli).map_err(|error| {
                            Error::internal("CPU use is out of range").with_source(error)
                        })?,
                        memory_mib: u32::try_from(memory / MIB).map_err(|error| {
                            Error::internal("memory use is out of range").with_source(error)
                        })?,
                    },
                );
            }
        }

        self.cpu_times = cpu_times;
        Ok(usages)
    }
}
