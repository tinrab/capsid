//! Controller schema migrations applied through accepted authority.

use super::*;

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
             CREATE TABLE IF NOT EXISTS volume_requests (
                 request TEXT PRIMARY KEY, record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS workloads (
                 id TEXT PRIMARY KEY, name TEXT UNIQUE, record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS workload_revisions (
                 id TEXT PRIMARY KEY, workload TEXT NOT NULL REFERENCES workloads(id), record TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS workload_requests (
                 request TEXT PRIMARY KEY, record TEXT NOT NULL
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
             INSERT OR IGNORE INTO workload_launches(request,workload,revision)
                 SELECT json_extract(record,'$.run_request'),workload,id FROM workload_revisions WHERE json_extract(record,'$.run_request') IS NOT NULL;
             UPDATE workload_revisions SET record=json_remove(record,'$.spec.replicas') WHERE json_extract(record,'$.spec.replicas') IS NOT NULL;
             UPDATE workloads SET record=json_set(record,'$.run_request',
                 (SELECT json_extract(r.record,'$.run_request') FROM workload_revisions r
                  WHERE r.id=json_extract(workloads.record,'$.revision')))
                 WHERE json_extract(record,'$.replicas') IS NULL AND json_extract(record,'$.run_request') IS NULL;
             UPDATE workload_requests SET record=json_set(record,
                 '$.revision',(SELECT json_extract(w.record,'$.revision') FROM workloads w
                     WHERE w.id=json_extract(workload_requests.record,'$.workload')),
                 '$.run_request',(SELECT json_extract(w.record,'$.run_request') FROM workloads w
                     WHERE w.id=json_extract(workload_requests.record,'$.workload')))
                 WHERE json_extract(record,'$.kind')='deploy' AND json_extract(record,'$.revision') IS NULL;
             UPDATE operations SET record=json_set(record, '$.attempt',
                 (SELECT json_extract(instances.record, '$.attempt') FROM instances
                  WHERE instances.id=json_extract(operations.record, '$.instance')))
                 WHERE json_extract(record, '$.attempt') IS NULL;
             "
        )?;
    private_network::initialize(connection)?;
    workloads::migrate_replicas(connection)?;
    workloads::migrate_scaling(connection)?;
    workload_sources::migrate(connection)?;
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
    egress::initialize(connection)?;
    connection.pragma_update(None, "user_version", CONTROLLER_SCHEMA_VERSION)?;
    connection.execute_batch("COMMIT;")?;
    Ok(())
}
