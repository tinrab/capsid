use capsid_database::records;
use capsid_error::{Error, Result};
use capsid_model::{
    NodeId,
    cluster::{MarkRequest, Marks},
};
use rusqlite::{Connection, params};

use crate::Registry;

const MARKS_BY_NODE: &str = "SELECT record FROM node_marks WHERE node = ?1";

const PUT_MARKS: &str = "
    INSERT INTO node_marks (node, record) VALUES (?1, ?2)
    ON CONFLICT(node) DO UPDATE SET record = excluded.record";

pub(crate) const DELETE_MARKS: &str = "DELETE FROM node_marks WHERE node = ?1";

const TAKES_MARKS: &str = "
    SELECT EXISTS(SELECT 1 FROM nodes WHERE id = ?1 AND role <> 'proxy' AND revoked_at IS NULL)";

// A host that joins again without marks in its token keeps those it has.
pub(crate) fn mark_joined(connection: &Connection, node: NodeId, marks: &Marks) -> Result<()> {
    if !marks.is_empty() {
        put(connection, node, marks)?;
    }
    Ok(())
}

fn put(connection: &Connection, node: NodeId, marks: &Marks) -> Result<()> {
    records::execute(
        connection,
        PUT_MARKS,
        params![node, records::encode(marks)?],
    )?;
    Ok(())
}

impl Registry {
    pub fn mark(&mut self, node: NodeId, request: &MarkRequest) -> Result<Marks> {
        let tx = self.connection.write()?;
        if !records::exists(&tx, TAKES_MARKS, [node])? {
            return Err(Error::not_found(
                "no worker or controller of the cluster has this node ID",
            ));
        }

        let current: Option<Marks> = records::get(&tx, MARKS_BY_NODE, [node])?;
        let marks = current.unwrap_or_default().changed(request)?;
        put(&tx, node, &marks)?;
        tx.commit()?;
        self.connection.commits().routes_changed();
        Ok(marks)
    }
}
