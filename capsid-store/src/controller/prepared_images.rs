use capsid_database::{Result, records};
use capsid_model::ProjectId;
use capsid_protocol::ContentDigest;
use rusqlite::params;

use crate::controller::ControllerStore;

const INSERT_PREPARED_IMAGE: &str = "
    INSERT INTO prepared_images (project, image) VALUES (?1, ?2)
    ON CONFLICT(project, image) DO NOTHING";

const PREPARED_IMAGE_EXISTS: &str =
    "SELECT EXISTS(SELECT 1 FROM prepared_images WHERE project = ?1 AND image = ?2)";

impl ControllerStore {
    // A project may name a prepared image by digest once it published it.
    pub fn record_prepared_image(&mut self, image: &ContentDigest) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        records::execute(&tx, INSERT_PREPARED_IMAGE, params![project, image])?;
        tx.commit()?;
        Ok(())
    }

    pub fn holds_prepared_image(&self, project: ProjectId, image: &ContentDigest) -> Result<bool> {
        records::exists(
            &self.connection,
            PREPARED_IMAGE_EXISTS,
            params![project, image],
        )
    }

    // Requests from the socket owner and the controller's own work are
    // trusted; a token must show its project holds what it names.
    pub fn requires_references(&self) -> bool {
        self.actor
            .as_ref()
            .is_some_and(|actor| *actor != capsid_model::access::Principal::Root)
    }
}
