//! Schema of the replicated cluster registry. Every controller creates it, so
//! only rows travel through the controller log.

use rusqlite::Connection;

use super::StoreError;
use crate::versions;

pub(super) fn migrate(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS identity(id INTEGER PRIMARY KEY CHECK(id=1),cluster TEXT NOT NULL,ca TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS tokens(hash TEXT PRIMARY KEY,role TEXT NOT NULL,expires INTEGER NOT NULL,node TEXT,csr_hash TEXT,certificate TEXT);
         CREATE TABLE IF NOT EXISTS nodes(id TEXT PRIMARY KEY,role TEXT NOT NULL,revoked INTEGER NOT NULL DEFAULT 0);
         CREATE TABLE IF NOT EXISTS certificates(hash TEXT PRIMARY KEY,node TEXT NOT NULL,receipt TEXT UNIQUE NOT NULL,csr_hash TEXT NOT NULL,expires INTEGER NOT NULL,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS controller_epoch(id INTEGER PRIMARY KEY CHECK(id=1),generation INTEGER NOT NULL CHECK(generation>=0));
         CREATE TABLE IF NOT EXISTS worker_sessions(node TEXT PRIMARY KEY,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS credential_recoveries(request TEXT PRIMARY KEY,node TEXT NOT NULL,csr_hash TEXT NOT NULL,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS proxy_routes(node TEXT PRIMARY KEY,workload TEXT NOT NULL,record TEXT NOT NULL);
         CREATE INDEX IF NOT EXISTS proxy_route_workload ON proxy_routes(workload);
         CREATE TABLE IF NOT EXISTS proxy_fences(node TEXT PRIMARY KEY,request TEXT NOT NULL,receipt TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS proxy_relays(node TEXT PRIMARY KEY,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS peer_bindings(node TEXT PRIMARY KEY,peer TEXT NOT NULL UNIQUE,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS peer_binding_receipts(request TEXT PRIMARY KEY,node TEXT NOT NULL,hash TEXT NOT NULL,expires INTEGER NOT NULL,record TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS retired_peer_keys(peer TEXT PRIMARY KEY,node TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS controllers(member INTEGER PRIMARY KEY CHECK(member>0),node TEXT UNIQUE NOT NULL,address TEXT NOT NULL,join_token TEXT UNIQUE);",
    )?;
    connection.pragma_update(None, "user_version", versions::STATE)?;
    Ok(())
}
