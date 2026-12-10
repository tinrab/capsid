mod calls;
mod catalogue;
mod runners;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    FunctionId,
    function::{Function, Revision, State},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{events, projects::path_to},
    named::{self, Named},
    scope::{Scope, in_scope},
};

pub(crate) use self::calls::counts;
pub use self::calls::{Followed, Interruption, Readable};
pub(crate) use self::catalogue::in_scope;
pub(crate) use self::runners::list as runners;
pub(crate) use self::runners::{idle, launch_source, owning_runner, retire, starting, warm};

const UPDATE_FUNCTION: &str = "UPDATE functions SET name = ?2, record = ?3 WHERE id = ?1";

const REVISION: &str = "SELECT record FROM function_revisions WHERE function = ?1 AND number = ?2";

impl Named for Function {
    type Id = FunctionId;

    const RESOURCE: Resource = Resource::Function;

    const BY_ID: &'static str = concat!(
        "
        SELECT record FROM functions
        WHERE id = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );

    const BY_NAME: &'static str = concat!(
        "
        SELECT record FROM functions
        WHERE name = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );
}

fn find(connection: &Connection, id: FunctionId) -> Result<Function> {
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

fn update(connection: &Connection, function: &Function) -> Result<()> {
    let before = find(connection, function.id)?;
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
    events::record(connection, Some(&before), function, UnixMillis::now())
}

fn revision(connection: &Connection, function: FunctionId, number: u32) -> Result<Revision> {
    records::find(
        connection,
        REVISION,
        params![function, number],
        Resource::Function,
        function,
    )
}

#[cfg(test)]
mod tests;
