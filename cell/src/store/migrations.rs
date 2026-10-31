//! Controller schema migrations applied through accepted authority.

use super::{
    StoreError, autoscale, checkpoints, children, dispatch, drain, egress, failure, job_groups,
    ledgers, management, pools, private_network, publications, registry_logins, remote_logs,
    secrets, templates, workspaces,
};
use crate::versions;
use rusqlite::Connection;

pub(super) fn migrate_controller(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
            "BEGIN IMMEDIATE;
             CREATE TABLE IF NOT EXISTS instances (
                 id TEXT PRIMARY KEY, name TEXT UNIQUE, creation_request TEXT UNIQUE NOT NULL,
                 record TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS instances_current_attempt
                 ON instances(json_extract(record, '$.attempt'));
             CREATE TABLE IF NOT EXISTS operations (
                 id TEXT PRIMARY KEY, request TEXT UNIQUE NOT NULL, record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS requests (
                 kind TEXT NOT NULL, request TEXT NOT NULL, record TEXT NOT NULL,
                 PRIMARY KEY(kind, request)
             );
             CREATE TABLE IF NOT EXISTS run_intents (
                 request TEXT PRIMARY KEY, name TEXT UNIQUE, record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS copy_requests (
                 request TEXT PRIMARY KEY, instance TEXT NOT NULL REFERENCES instances(id), action TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS copy_requests_instance ON copy_requests(instance);
             CREATE TABLE IF NOT EXISTS attempt_history (
                 id TEXT PRIMARY KEY, instance TEXT NOT NULL REFERENCES instances(id), record TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS attempt_history_instance ON attempt_history(instance);
             CREATE TABLE IF NOT EXISTS volumes (
                 id TEXT PRIMARY KEY, name TEXT UNIQUE, record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS completion_logs (
                 instance TEXT PRIMARY KEY REFERENCES instances(id), application BLOB NOT NULL, serial BLOB NOT NULL
             );
             CREATE TABLE IF NOT EXISTS workloads (
                 id TEXT PRIMARY KEY, name TEXT UNIQUE, record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS workload_revisions (
                 id TEXT PRIMARY KEY, workload TEXT NOT NULL REFERENCES workloads(id), record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS workload_sources (
                 revision TEXT PRIMARY KEY REFERENCES workload_revisions(id), record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS job_runs (
                 id TEXT PRIMARY KEY, workload TEXT NOT NULL REFERENCES workloads(id), record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS workload_launches (
                 request TEXT PRIMARY KEY, workload TEXT NOT NULL REFERENCES workloads(id),
                 revision TEXT NOT NULL REFERENCES workload_revisions(id)
             );
             "
        )?;
    private_network::initialize(connection)?;
    dispatch::initialize(connection)?;
    remote_logs::initialize(connection)?;
    management::initialize(connection)?;
    checkpoints::initialize(connection)?;
    templates::initialize(connection)?;
    pools::initialize(connection)?;
    autoscale::initialize(connection)?;
    drain::initialize(connection)?;
    failure::initialize(connection)?;
    job_groups::initialize(connection)?;
    workspaces::initialize(connection)?;
    #[cfg(target_os = "linux")]
    secrets::initialize(connection)?;
    #[cfg(target_os = "linux")]
    registry_logins::initialize(connection)?;
    egress::initialize(connection)?;
    ledgers::initialize(connection)?;
    publications::initialize(connection)?;
    children::initialize(connection)?;
    connection.pragma_update(None, "user_version", versions::STATE)?;
    connection.execute_batch("COMMIT;")?;
    Ok(())
}
