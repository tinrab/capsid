use capsid_core::units::DAY_MS;
use capsid_database::{Result, records};
use capsid_model::{
    ProjectId,
    image::{
        Image,
        steps::{StepImage, StepTarget},
        version::{ImageInspection, ImageSelector},
    },
    project::Share,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use super::{SEEN_IMAGE, USE_INTERVAL_MS, admit, ancestors, find_record, put_image, with_seen};
use crate::controller::{ControllerStore, bindings};

// How long a step's image stays after its last use.
const UNUSED_MS: u64 = 30 * DAY_MS;

const SEEN_BY_KEY: &str = with_seen!(
    "image_steps",
    "
    SELECT image FROM seen WHERE key = ?3 ORDER BY rank LIMIT 1"
);

const USE_BY_KEY: &str = with_seen!(
    "image_steps",
    "
    UPDATE image_steps SET used_at = ?4 WHERE used_at < ?5
        AND (project, key) IN (SELECT project, key FROM seen WHERE key = ?3)"
);

const USE_BY_IMAGE: &str = with_seen!(
    "image_steps",
    "
    UPDATE image_steps SET used_at = ?4 WHERE used_at < ?5
        AND (project, key) IN (SELECT project, key FROM seen WHERE image = ?3)"
);

// A step that the projects below already use stays shared with them.
const PUT_STEP: &str = "
    INSERT INTO image_steps (project, key, image, share, used_at) VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(project, key) DO UPDATE SET image = excluded.image, used_at = excluded.used_at,
        share = CASE WHEN share = 'private' THEN excluded.share ELSE share END";

const LIST_UNUSED: &str = "
    SELECT project, key, image FROM image_steps
    WHERE used_at <= ?1 AND (?2 IS NULL OR project = ?2)";

const DELETE_STEP: &str = "DELETE FROM image_steps WHERE project = ?1 AND key = ?2";

// An image that the project has only as a step, which has no name to show.
pub(crate) fn inspect(
    connection: &Connection,
    project: ProjectId,
    selector: &ImageSelector,
) -> Result<Option<ImageInspection>> {
    let ImageSelector::Id(id) = selector else {
        return Ok(None);
    };
    let ancestors = ancestors(connection, project)?;
    if !records::exists(connection, SEEN_IMAGE, params![project, ancestors, id])? {
        return Ok(None);
    }

    Ok(Some(ImageInspection {
        name: None,
        version: None,
        image: find_record(connection, id)?,
    }))
}

// Removes the steps of `project`, or of every project, that nobody used since
// `last` and that nothing runs from. Returns how many went.
pub(crate) fn remove_unused(
    connection: &Connection,
    project: Option<ProjectId>,
    last: UnixMillis,
) -> Result<usize> {
    let unused = records::rows(connection, LIST_UNUSED, params![last, project], |row| {
        Ok((
            row.get::<_, ProjectId>(0)?,
            row.get::<_, ContentDigest>(1)?,
            row.get::<_, ContentDigest>(2)?,
        ))
    })?;
    if unused.is_empty() {
        return Ok(0);
    }

    let used = bindings::images(connection)?;
    let mut removed = 0;
    for (project, key, image) in unused {
        if !used.contains(&image) {
            removed += records::execute(connection, DELETE_STEP, params![project, key])?;
        }
    }
    Ok(removed)
}

pub(crate) fn expire(connection: &Connection, now: UnixMillis) -> Result<()> {
    remove_unused(connection, None, now.before(UNUSED_MS))?;
    Ok(())
}

impl ControllerStore {
    // What the step with this key made, for a build that goes on from it.
    pub fn use_image_step(
        &mut self,
        key: &ContentDigest,
        now: UnixMillis,
    ) -> Result<Option<StepImage>> {
        self.note_step_use(USE_BY_KEY, key, now)?;
        let project = self.project();
        let ancestors = ancestors(&self.connection, project)?;
        let image = records::row(
            &self.connection,
            SEEN_BY_KEY,
            params![project, ancestors, key],
            |row| row.get(0),
        )?;
        Ok(image.map(|image| StepImage {
            key: key.clone(),
            image,
        }))
    }

    // Notes that something is launched from an image without a name.
    pub(crate) fn use_step_image(&mut self, image: &ContentDigest, now: UnixMillis) -> Result<()> {
        self.note_step_use(USE_BY_IMAGE, image, now)
    }

    fn note_step_use(
        &mut self,
        statement: &'static str,
        digest: &ContentDigest,
        now: UnixMillis,
    ) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        let ancestors = ancestors(&tx, project)?;
        let last = now.before(USE_INTERVAL_MS);
        let values = params![project, ancestors, digest, now, last];
        if records::execute(&tx, statement, values)? > 0 {
            tx.commit()?;
        }
        Ok(())
    }

    // Keeps what a step made, in place of what it made before. The leader has
    // the image's blobs.
    pub fn add_image_step(
        &mut self,
        step: &StepTarget,
        image: &Image,
        now: UnixMillis,
    ) -> Result<StepImage> {
        let project = self.project();
        let share = if step.shared {
            Share::Subtree
        } else {
            Share::Private
        };
        let tx = self.connection.write()?;
        put_image(&tx, image, now)?;
        admit(&tx, self.home, project, &image.blobs())?;
        records::execute(
            &tx,
            PUT_STEP,
            params![project, step.key, image.id(), share, now],
        )?;
        tx.commit()?;
        Ok(StepImage {
            key: step.key.clone(),
            image: image.id().clone(),
        })
    }
}
