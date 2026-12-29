mod calls;
mod catalogue;
mod runners;
mod steps;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    FunctionId, ProjectId,
    event::{Detail, Kind as EventKind},
    function::{Function, Revision, State},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

pub use self::calls::{Followed, Interruption, Readable};
pub(crate) use self::{
    calls::counts,
    catalogue::in_scope,
    runners::{idle, launch_source, list as runners, owning_runner, retire, starting, warm},
};
use crate::{
    controller::{events, projects::path_to},
    named,
    scope::Scope,
};

const INSERT_FUNCTION: &str =
    "INSERT INTO functions (id, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const UPDATE_FUNCTION: &str = "UPDATE functions SET name = ?2, record = ?3 WHERE id = ?1";

const REVISION_BY_NUMBER: &str =
    "SELECT record FROM function_revisions WHERE function = ?1 AND number = ?2";

named::named!(Function {
    id: FunctionId,
    resource: Function,
    table: "functions"
});

impl events::Evented for Function {
    const KIND: EventKind = EventKind::Function;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.name.to_string())
    }

    fn state(&self) -> String {
        self.state.to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let mut details = Vec::new();
        if before.is_none_or(|before| before.revision != after.revision) {
            details.push(Detail::Deployed {
                revision: after.revision,
            });
        }

        let sandboxes = |function: &Self| (function.warm, function.max_sandboxes);
        if before.is_none_or(|before| sandboxes(before) != sandboxes(after)) {
            details.push(Detail::Sandboxes {
                warm: after.warm,
                max: after.max_sandboxes,
            });
        }

        details.extend(events::new_reason(
            before.and_then(|before| before.blocked.as_ref()),
            after.blocked.as_ref(),
        ));
        details
    }
}

pub(crate) fn find(connection: &Connection, id: FunctionId) -> Result<Function> {
    named::find_id::<Function>(connection, &id)
}

pub(crate) fn name(connection: &Connection, id: FunctionId) -> Result<String> {
    Ok(find(connection, id)?.name.to_string())
}

// A function in scope, or the nearest one that a project above shares.
pub(crate) fn find_callable(
    connection: &Connection,
    scope: Scope,
    target: impl Into<Target<FunctionId>>,
) -> Result<Function> {
    let target = target.into();
    if let Some(function) = named::get_named(connection, scope, &target)? {
        return Ok(function);
    }

    if let Some(project) = scope.project() {
        for above in path_to(connection, project)?.iter().rev() {
            let found: Option<Function> =
                named::get_named(connection, Scope::Project(above.id), &target)?;
            if let Some(function) = found.filter(|function| function.shared) {
                return Ok(function);
            }
        }
    }
    Err(StoreError::missing(Resource::Function, target.to_string()))
}

fn ensure_active(function: &Function) -> Result<()> {
    if function.state != State::Active {
        return Err(StoreError::conflict("the function is being removed"));
    }
    Ok(())
}

fn insert(connection: &Connection, function: &Function, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        INSERT_FUNCTION,
        params![
            function.id,
            function.project,
            function.name,
            records::encode(function)?
        ],
    )?;
    events::record(connection, None, function, now)
}

fn update(connection: &Connection, function: &Function, now: UnixMillis) -> Result<()> {
    let before = find(connection, function.id)?;
    if before == *function {
        return Ok(());
    }

    records::update(
        connection,
        UPDATE_FUNCTION,
        params![
            function.id,
            (function.state == State::Active).then_some(&function.name),
            records::encode(function)?
        ],
        Resource::Function,
        function.id,
    )?;
    events::record(connection, Some(&before), function, now)
}

fn revision(connection: &Connection, function: FunctionId, number: u32) -> Result<Revision> {
    records::find(
        connection,
        REVISION_BY_NUMBER,
        params![function, number],
        Resource::Function,
        function,
    )
}

#[cfg(test)]
mod tests;
