// Changes of sandboxes that were started already. The worker finds one in the
// instance's record, and the supervisor of its attempt takes it on.

use capsid_database::{Result, StoreError};
use capsid_model::{
    DesiredState, Instance, InstanceId, ObservedState, ProjectId, Valid, Validate as _,
    change::{Change, ChangeRequest},
    time::UnixMillis,
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, egress, functions,
        instances::{find, update_instance},
        pools,
        projects::{policy, terms_for},
        workloads,
    },
    receipts::{self, RequestKind},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    instance: InstanceId,

    change: Change,
}

impl ControllerStore {
    pub fn change_instance(
        &mut self,
        id: InstanceId,
        request: ChangeRequest,
        now: UnixMillis,
    ) -> Result<Instance> {
        let ChangeRequest { request_id, change } = request;
        change.validate()?;
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Change,
            request_id,
            |old: Receipt| (old.instance == id && old.change == change).then_some(()),
        )?;
        let mut instance = find(&tx, id)?;
        if replayed.is_some() {
            return Ok(instance);
        }

        check_owner(&tx, &instance)?;
        apply(&tx, self.home, &mut instance, &change, now)?;
        update_instance(&tx, &instance, now)?;
        let receipt = Receipt {
            instance: id,
            change,
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Change,
            request_id,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(instance)
    }

    // Whether the sandbox runs with every change made to it, as far as its
    // worker said.
    pub fn runs_as_changed(&self, instance: &Instance) -> Result<bool> {
        if !matches!(instance.observed, ObservedState::Running { .. }) {
            return Ok(true);
        }
        Ok(instance.runs_as_changed() && self.follows_newest_egress(instance)?)
    }
}

// The spec of what something else keeps running is that owner's to change.
fn check_owner(connection: &Connection, instance: &Instance) -> Result<()> {
    if instance.desired == DesiredState::Absent || instance.replaced_by.is_some() {
        return Err(StoreError::conflict("the sandbox is being removed"));
    }

    let id = instance.id;
    let owner = if workloads::get_owner(connection, id)?.is_some() {
        "a workload, which a deployment changes"
    } else if pools::get_owning_member(connection, id)?.is_some() {
        "a pool, which `capsid pool put` changes"
    } else if functions::owning_runner(connection, id)?.is_some() {
        "a function, which a deployment changes"
    } else {
        return Ok(());
    };
    Err(StoreError::conflict(format!(
        "the sandbox belongs to {owner}"
    )))
}

fn apply(
    connection: &Connection,
    home: Option<ProjectId>,
    instance: &mut Instance,
    change: &Change,
    now: UnixMillis,
) -> Result<()> {
    let Change {
        lifetime,
        sleep_after,
        tags,
        egress,
    } = change;
    let mut spec = instance.spec.clone();
    if !tags.is_empty() {
        spec.tags = spec.tags.changed(tags)?;
    }

    if let Some(after) = sleep_after {
        spec.sleep_after_ms = after.ms();
    }

    if let Some(egress) = egress {
        spec.egress = egress::allowed::changed(connection, instance, egress)?;
        egress::validate_selection(connection, instance.project, spec.egress)?;
        policy::check_egress(connection, home, instance.project, spec.egress)?;
    }

    if let Some(lifetime) = lifetime {
        spec.lifetime_ms = lifetime.ms();
        let runs = instance.desired == DesiredState::Running || instance.sleep.is_some();
        // What a run had counts, or one could be extended for ever.
        let had = if runs {
            now.as_ms().saturating_sub(instance.runs_since.as_ms())
        } else {
            0
        };
        terms_for(connection, instance.project, home)?
            .check_instance_lifetime(lifetime.ms().map(|ms| ms.saturating_add(had)))?;
        if runs {
            instance.lifetime_ends_at = lifetime.ms().map(|ms| now.after(ms));
        }
    }

    instance.spec = Valid::create(spec)?.into_inner();
    instance.changes += 1;
    Ok(())
}
