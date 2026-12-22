use capsid_database::{Resource, Result, StoreError, target::Target};
use capsid_model::{
    Instance, InstanceId, Name, RequestId, WorkloadId,
    event::Detail,
    time::UnixMillis,
    workload::{State, Workload},
};
use capsid_protocol::lifecycle::Command;

use crate::{
    controller::{
        ControllerStore, events, instances,
        workloads::{Request, find_revision, get_owner},
    },
    named,
    receipts::{self, RequestKind},
};

// The replica a workload's action runs in, and the action.
pub struct ActionRun {
    pub ordinal: u16,

    pub instance: Instance,

    pub action: Command,
}

impl ControllerStore {
    // Picks the replica of `target` that runs `action`: the one with
    // `ordinal`, or the lowest ready one, and records the run as an event. A
    // sleeping one counts, since the command wakes it. A retry gets the
    // replica of the first try, whose guest replays the command.
    pub fn start_action(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        request: RequestId,
        action: &Name,
        ordinal: Option<u16>,
        now: UnixMillis,
    ) -> Result<ActionRun> {
        let by = self.requester().actor.map(|actor| actor.to_string());
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Workload,
            request,
            |old: Request| match old {
                Request::Action {
                    target: original,
                    workload,
                    action: started,
                    ordinal: asked,
                    replica,
                    instance,
                } if started == *action
                    && asked == ordinal
                    && target.matches(&workload, &original) =>
                {
                    Some((replica, instance))
                }
                _ => None,
            },
        )?;
        let workload = named::find_named::<Workload>(&tx, self.scope, &target)?;
        let template = find_revision(&tx, workload.revision)?.spec;
        let spec = template.actions.get(action).cloned().ok_or_else(|| {
            StoreError::missing(Resource::Action, format!("{}/{action}", workload.name))
        })?;
        if let Some((ordinal, instance)) = replayed {
            return Ok(ActionRun {
                ordinal,
                instance: instances::find(&tx, instance)?,
                action: spec,
            });
        }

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

        let (replica, instance) = ready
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
                ordinal: replica,
                instance: instance.id,
                by,
            },
            now,
        )?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            request,
            &Request::Action {
                target: target.to_string(),
                workload: workload.id,
                action: action.clone(),
                ordinal,
                replica,
                instance: instance.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(ActionRun {
            ordinal: replica,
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
        match get_owner(&tx, instance)? {
            Some(owner) if owner.id == workload.id => Ok(()),
            _ => Err(StoreError::missing(
                Resource::Instance,
                instance.to_string(),
            )),
        }
    }
}
