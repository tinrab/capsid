use capsid_core::units::mib;
use capsid_database::{Result, records};
use capsid_model::{Instance, NodeId};
use capsid_placement::{Demand, node::Report, reservation::Reservations};
use rusqlite::Connection;

use crate::controller::{management, placement::ended, volumes};

const LIST_WORKER_INSTANCES: &str =
    "SELECT record FROM instances WHERE node = ?1 AND state <> 'removed'";

// What a worker sets aside for copies into its stopped sandboxes and for the
// volumes it makes and deletes.
pub(crate) fn set_aside(
    connection: &Connection,
    node: NodeId,
    report: &Report,
) -> Result<Reservations> {
    Ok(management::reservations(connection, node, report)?
        + volumes::reservations(connection, node)?)
}

// What a worker has given out: what it sets aside, the disk of each of its
// instances, and the memory of those that have not ended.
pub(crate) fn committed(
    connection: &Connection,
    node: NodeId,
    report: &Report,
) -> Result<Reservations> {
    let mut committed = set_aside(connection, node, report)?;
    for instance in records::list::<Instance>(connection, LIST_WORKER_INSTANCES, [node])? {
        let memory = if ended(connection, &instance)? {
            Reservations::default()
        } else {
            Demand::from(&instance.spec).reservations(report.overhead_mib(), report.network_mib())
        };
        committed += Reservations {
            disk_bytes: mib(u64::from(instance.spec.resources.writable_mib)),
            ..memory
        };
    }
    Ok(committed)
}
