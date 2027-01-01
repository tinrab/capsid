use std::{fs, path::Path};

use capsid_core::IgnoreNotFound;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    AuthorityEpoch, NodeId,
    cluster::{ERA_BITS, Endpoint},
    time::UnixMillis,
};
use capsid_raft::{LogStore, MemberId, Restored, log_end, salvage, seed};
use rusqlite::{Connection, params};
use serde::Serialize;

use crate::{
    database::{Database, registry_path},
    hold,
    log::{
        EPOCH_LABEL, ERA_LABEL, JOINING_LABEL, MEMBER_LABEL, beside, label, log_path, number,
        regular, replaced_path,
    },
    replica::FIRST_MEMBER,
};

// The start of 2026, from which eras count the seconds.
const FIRST_ERA: UnixMillis = UnixMillis::from_ms(1_767_225_600_000);

const GENERATION: &str = "SELECT generation FROM controller_epoch WHERE id = 1";

const BEGIN_ERA: &str =
    "UPDATE controller_epoch SET generation = ?1, restored_at = ?2 WHERE id = 1";

const CONTROLLER_ADDRESS: &str = "SELECT address, api FROM controllers WHERE node = ?1";

const REVOKE_CONTROLLERS: &str =
    "UPDATE nodes SET revoked_at = ?1 WHERE role = 'controller' AND revoked_at IS NULL";

// Also a host that ran a controller before, which was removed or lost.
pub const ADMIT_CONTROLLER: &str = "
    INSERT INTO nodes (id, role) VALUES (?1, 'controller')
    ON CONFLICT(id, role) DO UPDATE SET revoked_at = NULL";

const OTHER_CONTROLLERS: &str = "SELECT node FROM controllers WHERE node <> ?1 ORDER BY member";

const DELETE_CONTROLLERS: &str = "DELETE FROM controllers";

const INSERT_CONTROLLER: &str =
    "INSERT INTO controllers (member, node, address, api) VALUES (?1, ?2, ?3, ?4)";

const REVOKE_NODE: &str = "UPDATE nodes SET revoked_at = COALESCE(revoked_at, ?2) WHERE id = ?1";

// So that a host that joined since isn't taken in.
const REVOKE_UNKNOWN: &str = "
    INSERT INTO nodes (id, role, revoked_at)
    SELECT ?1, 'worker', ?2
    WHERE NOT EXISTS (SELECT 1 FROM nodes WHERE id = ?1 AND role <> 'controller')";

// A token may have been spent after the state that is restored.
const DELETE_TOKENS: &str = "DELETE FROM enrollment_tokens";

const EXPECTED_WORKERS: &str = "
    SELECT id FROM nodes WHERE role = 'worker' AND revoked_at IS NULL AND id <> ?1 ORDER BY id";

// Each worker's next polls adopt what it accepted after the restored state.
const ADOPT_CHANNELS: &str = "
    UPDATE execution_channels
    SET record = json_set(record, '$.adopt', json('true'), '$.restored', json('true'))";

// Workers may have seen newer generations of what these fence than the restored
// state has. Adding the era passes them, and any that another restore handed out.
const PASS_GENERATIONS: [&str; 4] = [
    // The versions of shards count on past this one, and every worker gets the
    // lists of ledgers from the start.
    "UPDATE ledgers
     SET record = json_set(
        record, '$.forgotten', COALESCE(json_extract(record, '$.forgotten'), 0) + ?1
     )",
    // Its workers have to say first whether its replicas moved since.
    "UPDATE ledger_shards
     SET version = version + ?1,
        record = json_set(
        record,
        '$.version', version + ?1,
        '$.generation', json_extract(record, '$.generation') + ?1,
        '$.recovering', json_object(
            'generation', COALESCE(
                json_extract(record, '$.recovering.generation'),
                json_extract(record, '$.generation')
            )
        )
     )
     WHERE json_extract(record, '$.generation') > 0",
    "UPDATE durable_shards
     SET generation = generation + ?1,
         record = json_set(record, '$.generation', generation + ?1)
     WHERE generation > 0",
    "UPDATE durable_classes
     SET record = json_set(
        record, '$.last_generation', COALESCE(json_extract(record, '$.last_generation'), 0) + ?1
     )",
];

const PUT_SOURCE: &str =
    "INSERT OR REPLACE INTO offsite_source (id, record, envelope) VALUES (1, ?1, ?2)";

// The controller that goes on alone with a cluster whose controllers were lost.
#[derive(Debug, Clone)]
pub struct Successor {
    pub node: NodeId,

    // Where other hosts reach it; by default where they reached the controller
    // that it follows.
    pub endpoint: Option<Endpoint>,

    // Hosts that must not come back, though the state may not know them.
    pub revoke: Vec<NodeId>,

    // The bucket that the state comes from.
    pub source: Option<OffsiteSource>,

    pub now: UnixMillis,
}

// A bucket with a backup, as `capsid-store` records and seals it.
#[derive(Debug, Clone)]
pub struct OffsiteSource {
    pub record: String,

    pub envelope: Vec<u8>,
}

// What a successor starts from.
#[derive(Debug, Clone)]
pub struct Succession {
    pub member: MemberId,

    // The last entry that the state has.
    pub index: u64,

    pub endpoint: Option<Endpoint>,

    // The workers that the cluster expects to come back.
    pub expected: Vec<NodeId>,

    // The hosts of the other controllers it had, which come back once they join
    // again.
    pub lost: Vec<NodeId>,
}

// The first generation of the era after `generation`. An era is a time, so that
// restoring a snapshot twice gives two eras.
fn next_era(generation: u64, now: UnixMillis) -> u64 {
    let seconds = now.duration_since(FIRST_ERA).as_secs();
    ((generation >> ERA_BITS) + 1).max(seconds)
}

fn address(
    registry: &Connection,
    node: NodeId,
) -> Result<Option<(Option<String>, Option<String>)>> {
    records::row(registry, CONTROLLER_ADDRESS, [node], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })
}

struct Replaced {
    era: u64,

    endpoint: Option<Endpoint>,

    lost: Vec<NodeId>,

    expected: Vec<NodeId>,
}

// Makes the successor the only controller in the registry, in a new era.
fn replace_controllers(
    registry: &Path,
    member: MemberId,
    predecessor: NodeId,
    successor: &Successor,
) -> Result<Replaced> {
    let Successor {
        node,
        endpoint,
        revoke,
        now,
        source: _,
    } = successor;
    let mut registry = Connection::open(registry)?;
    let tx = registry.transaction()?;
    let generation: u64 = records::value(&tx, GENERATION, [])?.ok_or_else(|| {
        StoreError::conflict("the state has no cluster: its controller never finished joining one")
    })?;
    let era = next_era(generation, *now);
    records::execute(&tx, BEGIN_ERA, params![era << ERA_BITS, now])?;
    let (known, api) = match address(&tx, *node)? {
        Some(own) => own,
        None => address(&tx, predecessor)?.unwrap_or_default(),
    };
    let known = known
        .map(|known| known.parse::<Endpoint>())
        .transpose()
        .map_err(|error| {
            StoreError::corrupt("the registry holds an invalid controller address")
                .with_source(error)
        })?;
    let endpoint = endpoint.or(known);
    // The network API stays where it was only on the host that served it.
    let api = api.filter(|_| endpoint == known);
    records::execute(&tx, REVOKE_CONTROLLERS, [now])?;
    records::execute(&tx, ADMIT_CONTROLLER, [node])?;
    let mut lost: Vec<NodeId> = records::values(&tx, OTHER_CONTROLLERS, [node])?;
    lost.retain(|lost| !revoke.contains(lost));
    records::execute(&tx, DELETE_CONTROLLERS, [])?;
    records::execute(
        &tx,
        INSERT_CONTROLLER,
        params![
            member,
            node,
            endpoint.map(|endpoint| endpoint.to_string()),
            api
        ],
    )?;
    records::execute(&tx, DELETE_TOKENS, [])?;
    for node in revoke {
        records::execute(&tx, REVOKE_NODE, params![node, now])?;
        records::execute(&tx, REVOKE_UNKNOWN, params![node, now])?;
    }

    let mut expected: Vec<NodeId> = records::values(&tx, EXPECTED_WORKERS, [node])?;
    expected.retain(|worker| !lost.contains(worker));
    tx.commit()?;
    Ok(Replaced {
        era,
        endpoint,
        lost,
        expected,
    })
}

// Makes the channels of workers wait for their inventories, starts their
// generations past those of any controller of an earlier era, and has them keep
// what this state doesn't name.
fn fence_workers(controller: &Path, era: u64, successor: &Successor) -> Result<()> {
    let mut store = Connection::open(controller)?;
    let tx = store.transaction()?;
    records::execute(&tx, ADOPT_CHANNELS, [])?;
    for pass in PASS_GENERATIONS {
        records::execute(&tx, pass, [era])?;
    }

    if let Some(OffsiteSource { record, envelope }) = &successor.source {
        records::execute(&tx, PUT_SOURCE, params![record, envelope])?;
    }

    hold::begin(&tx, successor.now)?;
    tx.commit()?;
    Ok(())
}

// Makes databases that no controller serves the state of `successor` alone, which
// follows `predecessor`, and starts their log.
pub(crate) fn succeed(
    controller: &Path,
    restored: &Restored,
    epoch: AuthorityEpoch,
    member: MemberId,
    predecessor: NodeId,
    successor: &Successor,
) -> Result<Succession> {
    if successor.revoke.contains(&successor.node) {
        return Err(StoreError::invalid(
            "the host of the new controller can't be revoked",
        ));
    }

    let registry = registry_path(controller);
    let Replaced {
        era,
        endpoint,
        lost,
        expected,
    } = replace_controllers(&registry, member, predecessor, successor)?;
    fence_workers(controller, era, successor)?;

    let log = log_path(controller);
    let databases = [
        (Database::Controller.as_str(), controller),
        (Database::Registry.as_str(), registry.as_path()),
    ];
    seed(&log, &databases, restored, member)?;
    let store = LogStore::open(&log)?;
    store.put_label(EPOCH_LABEL, &epoch.to_string())?;
    store.put_label(ERA_LABEL, &era.to_string())?;
    if member != FIRST_MEMBER {
        store.put_label(MEMBER_LABEL, &member.to_string())?;
    }
    Ok(Succession {
        member,
        index: restored.index(),
        endpoint,
        expected,
        lost,
    })
}

// How far the state of a stopped controller goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Survivor {
    pub member: MemberId,

    // Of the last entry of its log, which decides between two survivors.
    pub term: u64,

    // That entry, which may never have been committed.
    pub last: u64,

    // The last one that it knew to be.
    pub applied: u64,

    // When it last wrote to its log, also only a vote.
    pub active_at: UnixMillis,

    // Whether it stopped for controllers of a newer era.
    pub replaced: bool,
}

fn active_at(log: &Path) -> Result<UnixMillis> {
    let mut newest = fs::metadata(log)?.modified()?;
    if let Some(journal) = fs::metadata(beside(log, "-wal")).ignore_not_found()? {
        newest = newest.max(journal.modified()?);
    }
    Ok(newest.into())
}

pub fn inspect_survivor(controller: &Path) -> Result<Survivor> {
    let log = log_path(controller);
    if !regular(&log)? {
        return Err(StoreError::not_found(
            "this state directory holds no controller",
        ));
    }

    let active_at = active_at(&log)?;
    let labels = LogStore::read(&log)?;
    let end = match labels.label(JOINING_LABEL)? {
        Some(_) => None,
        None => log_end(&log)?,
    }
    .ok_or_else(|| {
        StoreError::conflict(
            "this controller never finished joining its cluster, so it has no state to go on with",
        )
    })?;
    Ok(Survivor {
        member: number(&labels, MEMBER_LABEL)?.unwrap_or(FIRST_MEMBER),
        term: end.term,
        last: end.index,
        applied: end.applied,
        active_at,
        replaced: regular(&replaced_path(controller))?,
    })
}

// Builds the state of `successor` in `directory` from that of the stopped
// controller it is, with every entry of the log, also one that the others never
// confirmed: a client may have been told of it.
pub fn rebuild(controller: &Path, directory: &Path, successor: &Successor) -> Result<Succession> {
    let survivor = inspect_survivor(controller)?;
    let log = log_path(controller);
    let registry = registry_path(controller);
    let databases = [
        (Database::Controller.as_str(), controller),
        (Database::Registry.as_str(), registry.as_path()),
    ];
    let restored = salvage(&log, &databases, directory)?;
    let name = controller
        .file_name()
        .ok_or_else(|| StoreError::invalid("the controller database has no file name"))?;
    succeed(
        &directory.join(name),
        &restored,
        label(&log)?,
        survivor.member,
        successor.node,
        successor,
    )
}

#[cfg(test)]
mod tests;
