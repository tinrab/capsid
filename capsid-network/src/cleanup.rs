use std::time::Duration;

use capsid_error::{Error, Result};
use capsid_host::AttemptDir;
use capsid_model::{AttemptId, ProcessIdentity};

use crate::{
    FaultPoint,
    command::{self, Link, Namespace, THREAD_NAMESPACE},
    daemons::{self, Kind},
    lease::LeaseRecord,
    policy::LEASE_SET,
};

const TERMINATION_TIMEOUT: Duration = Duration::from_secs(2);

// Collects the network of an attempt whose supervisor has died.
pub fn cleanup(directory: &AttemptDir, attempt: AttemptId) -> Result<()> {
    let Some(lease) = LeaseRecord::read(directory)? else {
        return Ok(());
    };
    if !lease.valid(attempt) {
        return Err(Error::conflict("invalid network lease ownership"));
    }

    if lease.host_boot_id != capsid_host::boot_id()? {
        return Ok(());
    }

    if capsid_host::process_is_live(&lease.supervisor)? {
        return Err(Error::busy("network supervisor remains live"));
    }

    for (kind, process) in lease.daemons() {
        capsid_host::terminate_process(process)?;
        await_termination(process, kind)?;
    }
    release(&lease, None)
}

fn await_termination(process: &ProcessIdentity, kind: Kind) -> Result<()> {
    capsid_core::poll_until(TERMINATION_TIMEOUT, daemons::POLL_INTERVAL, || {
        Ok::<_, Error>((!capsid_host::process_is_live(process)?).then_some(()))
    })?
    .ok_or_else(|| Error::timed_out(format!("{} termination remains uncertain", kind.as_str())))
}

// Deletes the node end of the uplink and the node table, after checking that
// both still carry this lease's ownership marks.
pub(crate) fn release(lease: &LeaseRecord, fault_point: Option<FaultPoint<'_>>) -> Result<()> {
    if !lease.uplink.exists() {
        return Ok(());
    }

    let reach = |name| fault_point.map_or(Ok(()), |fault_point| fault_point.reach(name));
    if daemons::namespace(THREAD_NAMESPACE)? != lease.parent_namespace {
        return Err(Error::conflict(
            "network lease belongs to another node namespace",
        ));
    }

    let interface = lease.interface();
    let owner = lease.owner();
    let links: Vec<Link> = command::ip_json(Namespace::Current, &["link", "show"])?;
    if let Some(link) = links.iter().find(|link| link.ifname == interface) {
        if link.ifalias.as_deref() != Some(owner.as_str()) {
            return Err(Error::conflict(
                "refusing to delete a network interface with different ownership",
            ));
        }

        command::ip(Namespace::Current, &["link", "delete", &interface])?;
    }

    reach("network_link_deleted")?;
    let name = lease.table();
    if command::nft_list(Namespace::Current, &["tables"])?
        .table(&name)
        .is_some()
    {
        let table = command::nft_list(Namespace::Current, &["table", command::FAMILY, &name])?;
        let owned = table
            .table(&name)
            .and_then(|table| table.comment.as_deref())
            == Some(owner.as_str());
        if !owned {
            return Err(Error::conflict(
                "refusing to delete a network table with different ownership",
            ));
        }

        if table
            .set(&name, LEASE_SET)
            .is_some_and(|set| !set.holds_only(lease.peer_ip()))
        {
            return Err(Error::conflict(
                "network lease uplink does not match its owned table",
            ));
        }

        // The table pins this subnet throughout deletion, including after a
        // supervisor dies and its abstract socket and interface disappear.
        command::delete_connections(lease.peer_ip())?;
        reach("network_conntrack_deleted")?;
        command::nft(
            Namespace::Current,
            &format!("delete table {} {name}", command::FAMILY),
        )?;
    }

    reach("network_table_deleted")
}
