mod calls;
mod catalogue;
mod runners;

use capsid_database::{Resource, Result, records};
use capsid_model::{
    FunctionId,
    function::{Function, Revision, State},
};
use rusqlite::{Connection, params};

use crate::{
    named::{self, Named},
    scope::in_scope,
};

pub use self::calls::Interruption;
pub(crate) use self::runners::{idle, launch_source, owning_runner, retire, starting};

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

fn update(connection: &Connection, function: &Function) -> Result<()> {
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
    )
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
