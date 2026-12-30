use capsid_error::Result;
use capsid_model::offsite::{BackupName, Location};
use capsid_offsite::Reader;
use capsid_store::OffsiteAccess;

use crate::offsite::{catalog::Catalog, repository};

// A backup whose list of files was read, which stays open while it is needed.
#[derive(Default)]
pub(crate) struct Source(Option<Opened>);

pub(crate) struct Opened {
    location: Location,

    backup: BackupName,

    pub(crate) catalog: Catalog,

    pub(crate) reader: Reader,
}

impl Source {
    pub(crate) async fn open(
        &mut self,
        access: OffsiteAccess,
        backup: BackupName,
    ) -> Result<&Opened> {
        let Self(opened) = self;
        opened.take_if(|opened| opened.backup != backup || opened.location != access.location);
        if let Some(opened) = opened {
            return Ok(opened);
        }

        let location = access.location.clone();
        let repository = repository(access)?;
        let index = repository.index(backup).await?;
        let files = repository.files(&index).await?;
        let catalog = Catalog::fetch(&repository, &index, &files).await?;
        Ok(opened.insert(Opened {
            location,
            backup,
            catalog,
            reader: Reader::new(repository, files),
        }))
    }

    pub(crate) fn reader(&self) -> Option<&Reader> {
        self.0.as_ref().map(|opened| &opened.reader)
    }

    pub(crate) fn close(&mut self) {
        self.0 = None;
    }
}
