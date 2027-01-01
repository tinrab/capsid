use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use capsid_database::{Result, StoreError};
use capsid_host::secret::{Context, SealingKey};
use capsid_model::{
    Instance, InstanceId, ProjectId, Valid,
    access::{Action, Object, ObjectKind, Verb},
    files::{CreateFileLink, Direction},
    time::UnixMillis,
};
use serde::{Deserialize, Serialize};

use crate::controller::{ControllerStore, edge::Opener};

const USE_FILES: Action = Action::new(ObjectKind::Instance, Verb::Exec);

const FILE_LINK_TTL: Duration = Duration::from_mins(10);

// What a link says. Nothing is stored for it, so it works any number of times
// until it ends; it is sealed, since it names who made it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkedFile {
    pub project: ProjectId,

    pub instance: InstanceId,

    pub direction: Direction,

    pub path: String,

    pub opener: Opener,

    pub expires_at: UnixMillis,
}

impl ControllerStore {
    // The link, as the last segment of its URL, and when it ends.
    pub fn create_file_link(
        &self,
        root: &SealingKey,
        instance: &Instance,
        create: Valid<CreateFileLink>,
        opener: Opener,
        now: UnixMillis,
    ) -> Result<(String, UnixMillis)> {
        let CreateFileLink { direction, path } = create.into_inner();
        let expires_at = opener.until(now + FILE_LINK_TTL);
        let file = LinkedFile {
            project: instance.project,
            instance: instance.id,
            direction,
            path,
            opener,
            expires_at,
        };
        let context = Context::file_link(self.authority_epoch())?;
        let sealed = root.seal(context, &serde_json::to_vec(&file)?)?;
        Ok((URL_SAFE_NO_PAD.encode(sealed), expires_at))
    }

    // The file that a link carries, while who made it may still use the
    // sandbox's files. The answer never says what is wrong with a link.
    pub fn open_file_link(
        &self,
        root: &SealingKey,
        link: &str,
        direction: Direction,
        now: UnixMillis,
    ) -> Result<LinkedFile> {
        let context = Context::file_link(self.authority_epoch())?;
        let file = URL_SAFE_NO_PAD
            .decode(link)
            .ok()
            .and_then(|sealed| root.open(context, &sealed).ok())
            .map(|opened| serde_json::from_slice::<LinkedFile>(opened.expose()))
            .transpose()?
            .filter(|file| file.direction == direction && now < file.expires_at);
        if let Some(file) = file {
            let instance = Object {
                kind: ObjectKind::Instance,
                id: file.instance.to_string(),
            };
            if self.admits(&file.opener, USE_FILES, &instance, file.project, now)? {
                return Ok(file);
            }
        }

        Err(StoreError::denied(format!(
            "this isn't a link for a file's {direction}, or it has ended"
        )))
    }
}
