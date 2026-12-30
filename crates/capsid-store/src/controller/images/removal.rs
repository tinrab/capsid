use std::collections::BTreeSet;

use capsid_core::units::HOUR_MS;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    ImageNameId, ProjectId,
    image::version::{ImageSelector, KEPT_VERSIONS, RemovedImages, Tagged, Version},
    project::Share,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use super::{Line, find_version, own_line, steps, versions};
use crate::controller::{
    ControllerStore,
    bindings::{self, Bound},
};

// How long an image stays that no version and no record names, for one that is
// about to get a name.
const UNNAMED_MS: u64 = HOUR_MS;

const LIST_LINES: &str = "SELECT record FROM image_names";

const LIST_PROJECT_LINES: &str = "SELECT record FROM image_names WHERE project = ?1 ORDER BY name";

const DELETE_LINE: &str = "DELETE FROM image_names WHERE id = ?1";

const DELETE_VERSION: &str = "DELETE FROM image_versions WHERE line = ?1 AND number = ?2";

// Whether the project has an image as a step, or by a version besides ?3@?4, or
// besides every version of ?3 for NULL.
const KEPT_OTHERWISE: &str = "
    SELECT EXISTS(SELECT 1 FROM image_versions v JOIN image_names n ON n.id = v.line
        WHERE n.project = ?1 AND v.image = ?2
            AND NOT (v.line = ?3 AND (?4 IS NULL OR v.number = ?4)))
        OR EXISTS(SELECT 1 FROM image_steps WHERE project = ?1 AND image = ?2)";

const LIST_UNNAMED: &str = "
    SELECT id FROM images
    WHERE added_at < ?1 AND id NOT IN (SELECT image FROM project_images)";

const DELETE_BLOBS: &str = "DELETE FROM image_blobs WHERE image = ?1";

const DELETE_IMAGE: &str = "DELETE FROM images WHERE id = ?1";

// Removes the versions past the newest that nothing uses. `added` counts one
// that is on its way.
pub(crate) fn trim(connection: &Connection, line: &Line, added: usize) -> Result<()> {
    let old: Vec<Version> = versions(connection, line.id)?
        .into_iter()
        .skip(KEPT_VERSIONS - added)
        .filter(|version| version.number != line.current)
        .collect();
    if old.is_empty() {
        return Ok(());
    }

    let used = bindings::images(connection)?;
    for version in old {
        if !used.contains(&version.image) {
            delete_version(connection, line.id, version.number)?;
        }
    }
    Ok(())
}

fn delete_version(connection: &Connection, line: ImageNameId, number: u32) -> Result<()> {
    records::execute(connection, DELETE_VERSION, params![line, number])?;
    Ok(())
}

fn delete_line(connection: &Connection, line: &Line) -> Result<Vec<Tagged>> {
    let versions = versions(connection, line.id)?;
    for version in &versions {
        delete_version(connection, line.id, version.number)?;
    }

    records::execute(connection, DELETE_LINE, [line.id])?;
    Ok(versions
        .iter()
        .map(|version| line.tagged(version))
        .collect())
}

// Refuses to take a version from a project that runs its image, or from others
// that it shares the name with. `number` is the only version that goes.
fn ensure_unused(
    connection: &Connection,
    project: ProjectId,
    line: &Line,
    number: Option<u32>,
    version: &Version,
) -> Result<()> {
    if records::exists(
        connection,
        KEPT_OTHERWISE,
        params![project, version.image, line.id, number],
    )? {
        return Ok(());
    }

    let users = bindings::users(connection, project, Bound::Image(&version.image))?;
    if !users.is_empty() {
        return Err(StoreError::conflict(format!(
            "image {}@{} is still used by {}; remove them first",
            line.name,
            version.number,
            users.join("; ")
        )));
    }

    if line.share == Share::Cluster && bindings::images(connection)?.contains(&version.image) {
        return Err(StoreError::conflict(format!(
            "image {}@{} is still used by projects that it's shared with; stop sharing it first",
            line.name, version.number
        )));
    }
    Ok(())
}

impl ControllerStore {
    // Removes a name with all of its versions, or the one version that
    // `selector` names. A name has a current version as long as it exists.
    pub fn remove_image(&mut self, selector: &str) -> Result<RemovedImages> {
        let (name, number) = selector.parse::<ImageSelector>()?.into_version()?;
        let project = self.project();
        let tx = self.connection.write()?;
        let line = own_line(&tx, project, &name)?;
        let one = number
            .map(|number| find_version(&tx, &line, number.get()))
            .transpose()?;
        let all = versions(&tx, line.id)?;
        let versions = match one {
            Some(version) if all.len() > 1 => {
                if version.number == line.current {
                    return Err(StoreError::conflict(format!(
                        "{}@{} is the current version; roll back to another one first, or remove {}",
                        line.name, version.number, line.name
                    )));
                }

                ensure_unused(&tx, project, &line, Some(version.number), &version)?;
                delete_version(&tx, line.id, version.number)?;
                vec![line.tagged(&version)]
            }
            _ => {
                for version in &all {
                    ensure_unused(&tx, project, &line, None, version)?;
                }
                delete_line(&tx, &line)?
            }
        };
        tx.commit()?;
        Ok(RemovedImages { versions, steps: 0 })
    }

    // Removes the names and the steps of the project that nothing uses and that
    // nobody used for a while.
    pub fn prune_images(&mut self, unused_for_ms: u64, now: UnixMillis) -> Result<RemovedImages> {
        let project = self.project();
        let tx = self.connection.write()?;
        let last = now.before(unused_for_ms);
        let used = bindings::images(&tx)?;
        let mut removed = Vec::new();
        for line in records::list::<Line>(&tx, LIST_PROJECT_LINES, [project])? {
            let versions = versions(&tx, line.id)?;
            let young = versions
                .iter()
                .map(|version| version.created_at)
                .chain(line.used_at)
                .any(|used| used > last);
            if !young && !versions.iter().any(|version| used.contains(&version.image)) {
                removed.extend(delete_line(&tx, &line)?);
            }
        }

        let steps = steps::remove_unused(&tx, Some(project), last)?;
        tx.commit()?;
        Ok(RemovedImages {
            versions: removed,
            steps,
        })
    }

    // Removes the old versions whose last user is gone, the steps that nobody
    // used for a month, and the images that no project has any more.
    pub fn expire_images(&mut self, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        for line in records::list::<Line>(&tx, LIST_LINES, [])? {
            trim(&tx, &line, 0)?;
        }

        steps::expire(&tx, now)?;
        let unnamed: BTreeSet<ContentDigest> =
            records::values(&tx, LIST_UNNAMED, [now.before(UNNAMED_MS)])?
                .into_iter()
                .collect();
        if !unnamed.is_empty() {
            let used = bindings::images(&tx)?;
            for image in unnamed.difference(&used) {
                records::execute(&tx, DELETE_BLOBS, [image])?;
                records::execute(&tx, DELETE_IMAGE, [image])?;
            }
        }
        tx.commit()
    }
}
