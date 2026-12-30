use capsid_error::Result;
use capsid_model::offsite::{BackupName, Location};
use capsid_offsite::Reader;
use capsid_store::OffsiteAccess;

use crate::offsite::repository;

// A backup whose list of files was read, which stays open while it is needed.
#[derive(Default)]
pub(crate) struct Source(Option<Opened>);

struct Opened {
    location: Location,

    backup: BackupName,

    reader: Reader,
}

impl Source {
    pub(crate) async fn open(
        &mut self,
        access: OffsiteAccess,
        backup: BackupName,
    ) -> Result<&Reader> {
        let Self(opened) = self;
        opened.take_if(|opened| opened.backup != backup || opened.location != access.location);
        if let Some(opened) = opened {
            return Ok(&opened.reader);
        }

        let location = access.location.clone();
        let repository = repository(access)?;
        let files = repository.files(&repository.index(backup).await?).await?;
        let opened = opened.insert(Opened {
            location,
            backup,
            reader: Reader::new(repository, files),
        });
        Ok(&opened.reader)
    }

    pub(crate) fn reader(&self) -> Option<&Reader> {
        self.0.as_ref().map(|opened| &opened.reader)
    }

    pub(crate) fn close(&mut self) {
        self.0 = None;
    }
}
