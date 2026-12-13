use std::collections::BTreeSet;

use capsid_database::{
    Resource, Result, StoreError,
    records::{self, encode, list},
};
use capsid_model::{
    ProjectId,
    bundle::{Bundle, Mount},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::{
    controller::ControllerStore,
    scope::{Scope, in_scope},
};

const HELD: &str = "SELECT EXISTS(SELECT 1 FROM bundles WHERE project = ?1 AND id = ?2)";

const INSERT_BUNDLE: &str = "
    INSERT INTO bundles (project, id, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(project, id) DO NOTHING";

const DELETE_BUNDLE: &str = "DELETE FROM bundles WHERE project = ?1 AND id = ?2";

const BUNDLE_EXISTS: &str = "SELECT EXISTS(SELECT 1 FROM bundles WHERE id = ?1)";

const LIST_BUNDLES: &str = concat!(
    "SELECT record FROM bundles
            WHERE ",
    in_scope!("?1"),
    "
            GROUP BY id ORDER BY id"
);

// A spec mounts only bundles its project pushed; bundle content is shared
// between projects, but references are not.
pub(crate) fn check(connection: &Connection, project: ProjectId, mounts: &[Mount]) -> Result<()> {
    for mount in mounts {
        held(connection, project, &mount.bundle)?;
    }
    Ok(())
}

fn held(connection: &Connection, project: ProjectId, id: &ContentDigest) -> Result<()> {
    if !records::exists(connection, HELD, params![project, id])? {
        return Err(StoreError::missing(Resource::Bundle, id.to_string()));
    }
    Ok(())
}

impl ControllerStore {
    // Bundles a request names outside a spec, such as an exec's, follow the
    // same rule; a caller that selected every project names any it holds.
    pub fn check_bundles(&self, mounts: &[Mount]) -> Result<()> {
        match self.scope {
            Scope::Project(project) | Scope::Subtree(project) => {
                check(&self.connection, project, mounts)
            }
            Scope::All => Ok(()),
        }
    }

    pub fn check_bundle(&self, id: &ContentDigest) -> Result<()> {
        match self.scope {
            Scope::Project(project) | Scope::Subtree(project) => {
                held(&self.connection, project, id)
            }
            Scope::All => Ok(()),
        }
    }

    // A recorded bundle stays on every controller until it is removed, so a
    // bundle pushed just before a failover still reaches the next leader.
    pub fn record_bundle(&mut self, bundle: &Bundle) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        records::execute(
            &tx,
            INSERT_BUNDLE,
            params![project, bundle.id, encode(bundle)?],
        )?;
        tx.commit()?;
        Ok(())
    }

    // Removes the project's reference and reports whether another project
    // still holds the content.
    pub fn remove_bundle(&mut self, id: &ContentDigest) -> Result<bool> {
        let project = self.project();
        let tx = self.connection.write()?;
        let removed = records::execute(&tx, DELETE_BUNDLE, params![project, id])?;
        if removed == 0 {
            return Err(StoreError::missing(Resource::Bundle, id.to_string()));
        }

        let held = records::exists(&tx, BUNDLE_EXISTS, [id])?;
        tx.commit()?;
        Ok(held)
    }

    pub fn list_bundles(&self) -> Result<Vec<Bundle>> {
        list(&self.connection, LIST_BUNDLES, [self.scope.glob()])
    }

    // Every bundle a recorded bundle, instance, pending run, or workload
    // revision names; the bundle sweep keeps these.
    pub fn referenced_bundles(&self) -> Result<BTreeSet<ContentDigest>> {
        let mut referenced: BTreeSet<_> = self
            .list_bundles()?
            .into_iter()
            .map(|bundle| bundle.id)
            .collect();
        for instance in self.all_instances()? {
            referenced.extend(instance.spec.bundles.into_iter().map(|mount| mount.bundle));
        }

        for run in self.list_pending_runs()? {
            referenced.extend(run.run.launch.bundles.into_iter().map(|mount| mount.bundle));
        }

        for revision in self.function_revisions()? {
            referenced.extend(
                revision
                    .sandbox
                    .bundles
                    .into_iter()
                    .map(|mount| mount.bundle),
            );
        }

        for class in self.list_durable_classes()? {
            referenced.extend(class.spec.bundles.into_iter().map(|mount| mount.bundle));
        }

        for workload in self.list_workloads()? {
            for revision in self.list_workload_revisions(workload.id)? {
                referenced.extend(
                    revision
                        .spec
                        .launch
                        .bundles
                        .into_iter()
                        .map(|mount| mount.bundle),
                );
            }
        }
        Ok(referenced)
    }
}

#[cfg(test)]
mod tests;
