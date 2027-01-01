use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    DesiredState, Operation, RequestId,
    checkpoint::{Checkpoint, CreateRequest},
    fork::{Fork, ForkRequest, State},
    restart::Origin,
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::controller::{ControllerStore, NewInstance, checkpoints, instances, projects};

const FORK_BY_ID: &str = "SELECT record FROM forks WHERE id = ?1";

const PUT_FORK: &str = "
    INSERT INTO forks (id, project, state, record)
    VALUES (?1, ?2, json_extract(?3, '$.state.kind'), ?3)
    ON CONFLICT(id) DO UPDATE SET state = excluded.state, record = excluded.record";

const LIST_ACTIVE_FORKS: &str = "
    SELECT record FROM forks WHERE state NOT IN ('started', 'failed') ORDER BY rowid";

fn get(connection: &Connection, id: RequestId) -> Result<Option<Fork>> {
    records::get(connection, FORK_BY_ID, [id])
}

fn put(connection: &Connection, fork: &Fork) -> Result<()> {
    records::execute(
        connection,
        PUT_FORK,
        params![
            fork.request.request_id,
            fork.project,
            records::encode(fork)?
        ],
    )?;
    Ok(())
}

impl ControllerStore {
    pub fn find_fork(&self, id: RequestId) -> Result<Fork> {
        let tx = self.connection.snapshot()?;
        match get(&tx, id)? {
            Some(fork) if projects::visible(&tx, self.scope, fork.project)? => Ok(fork),
            _ => Err(StoreError::missing(Resource::Fork, id.to_string())),
        }
    }

    // The fork that the request made already, of a sandbox if `live` and of a
    // checkpoint otherwise.
    pub fn replay_fork(
        &self,
        target: &str,
        live: bool,
        request: &ForkRequest,
    ) -> Result<Option<Fork>> {
        let tx = self.connection.snapshot()?;
        let Some(fork) = get(&tx, request.request_id)? else {
            return Ok(None);
        };
        let same = fork.request == *request
            && fork.target == target
            && fork.source.is_some() == live
            && projects::visible(&tx, self.scope, fork.project)?;
        if !same {
            return Err(StoreError::conflict(
                "request ID was already used for a different fork",
            ));
        }
        Ok(Some(fork))
    }

    // The forks that the controller still has something to do for.
    pub fn list_active_forks(&self) -> Result<Vec<Fork>> {
        records::list(&self.connection, LIST_ACTIVE_FORKS, [])
    }

    pub fn put_fork(&mut self, fork: &Fork) -> Result<()> {
        let tx = self.connection.write()?;
        put(&tx, fork)?;
        tx.commit()
    }

    // Captures the fork's source, which runs, in a checkpoint of the fork's own.
    pub fn capture_fork(&mut self, fork: &mut Fork, now: UnixMillis) -> Result<()> {
        let source = fork
            .source
            .ok_or_else(|| StoreError::conflict("the fork has no sandbox to capture"))?;
        let tx = self.connection.write()?;
        let instance = instances::find(&tx, source)?;
        let request = CreateRequest {
            request_id: RequestId::derived(fork.request.request_id, "capture"),
            instance: source.to_string(),
            name: None,
            keep_running: true,
            page_cache: None,
        };
        let record =
            checkpoints::admit_kept(&tx, self.home, &request, &instance, self.actor.clone(), now)?;
        fork.checkpoint = Some(record.id);
        put(&tx, fork)?;
        tx.commit()
    }

    // Creates every fork, or none when one of them is refused.
    pub fn start_fork<'a>(
        &mut self,
        fork: &mut Fork,
        instances: impl IntoIterator<Item = NewInstance<'a>>,
    ) -> Result<()> {
        self.create_instances_with(instances, |connection, creations| {
            fork.instances = creations
                .iter()
                .map(|creation| creation.instance.id)
                .collect();
            fork.state = State::Starting;
            put(connection, fork)
        })?;
        Ok(())
    }

    // Ends the fork, with the checkpoint that was taken for it.
    pub fn end_fork(&mut self, fork: &Fork, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        if fork.source.is_some()
            && let Some(checkpoint) = fork.checkpoint
        {
            checkpoints::drop_forked(&tx, checkpoint, now)?;
        }

        put(&tx, fork)?;
        tx.commit()
    }

    // Has every sandbox of the fork removed.
    pub fn undo_fork(&mut self, fork: &Fork, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        for (name, id) in fork.request.names.iter().zip(&fork.instances) {
            let request = RequestId::derived(fork.request.creation(name), "remove");
            if instances::find(&tx, *id)?.desired != DesiredState::Absent {
                instances::remove_in_transaction(&tx, None, *id, request, Origin::Rollout, now)?;
            }
        }

        put(&tx, fork)?;
        tx.commit()
    }

    // The operations that start the fork's sandboxes, in their order.
    pub fn list_fork_operations(&self, fork: &Fork) -> Result<Vec<Operation>> {
        let names = fork.request.names.iter();
        names
            .map(|name| {
                instances::find_operation_for_request(&self.connection, fork.request.creation(name))
            })
            .collect()
    }

    pub fn get_fork_checkpoint(&self, fork: &Fork) -> Result<Option<Checkpoint>> {
        fork.checkpoint
            .map(|id| checkpoints::find(&self.connection, id))
            .transpose()
    }
}
