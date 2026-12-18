use capsid_database::{Resource, Result, StoreError, target::Target};
use capsid_model::{
    Instance, InstanceId, Name, WorkloadId,
    event::Detail,
    time::UnixMillis,
    workload::{ActionSpec, State, Workload},
};

use crate::{
    controller::{
        ControllerStore, events, instances,
        workloads::{owner, revision},
    },
    named,
};

// The replica a workload's action runs in, and the action.
pub struct ActionRun {
    pub ordinal: u16,

    pub instance: Instance,

    pub action: ActionSpec,
}

impl ControllerStore {
    // Picks the replica of `target` that runs `action`: the one with
    // `ordinal`, or the lowest ready one, and records the run as an event. A
    // sleeping one counts, since the command wakes it.
    pub fn start_action(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        action: &Name,
        ordinal: Option<u16>,
        wall: UnixMillis,
    ) -> Result<ActionRun> {
        let by = self.requester().actor.map(|actor| actor.to_string());
        let tx = self.connection.write()?;
        let workload = named::find_named::<Workload>(&tx, self.scope, target)?;
        let template = revision(&tx, workload.revision)?.spec;
        let spec = template.actions.get(action).cloned().ok_or_else(|| {
            StoreError::missing(Resource::Action, format!("{}/{action}", workload.name))
        })?;
        let mut ready = Vec::new();
        for replica in &workload.replicas {
            if let State::Bound { instance } = replica.state
                && ordinal.is_none_or(|ordinal| ordinal == replica.ordinal)
            {
                let instance = instances::find(&tx, instance)?;
                if instance.serves_traffic() || instance.sleep.is_some() {
                    ready.push((replica.ordinal, instance));
                }
            }
        }

        let (ordinal, instance) = ready
            .into_iter()
            .min_by_key(|(ordinal, _)| *ordinal)
            .ok_or_else(|| match ordinal {
                Some(ordinal) => StoreError::busy(format!("replica {ordinal} is not ready")),
                None => StoreError::busy("no replica is ready"),
            })?;
        events::noted(
            &tx,
            &workload,
            Detail::Action {
                action: action.to_string(),
                ordinal,
                instance: instance.id,
                by,
            },
            wall,
        )?;
        tx.commit()?;
        Ok(ActionRun {
            ordinal,
            instance,
            action: spec,
        })
    }

    // Refuses a status read of an action in an instance `target` does not own,
    // so `workload.act` reaches no other instance's output.
    pub fn check_action_instance(
        &self,
        target: impl Into<Target<WorkloadId>>,
        instance: InstanceId,
    ) -> Result<()> {
        let tx = self.connection.snapshot()?;
        let workload = named::find_named::<Workload>(&tx, self.scope, target)?;
        match owner(&tx, instance)? {
            Some(owner) if owner.id == workload.id => Ok(()),
            _ => Err(StoreError::missing(
                Resource::Instance,
                instance.to_string(),
            )),
        }
    }
}
