use std::{collections::BTreeSet, fs, path::Path, str::FromStr};

use capsid_core::IgnoreNotFound;
use capsid_error::Result;
use capsid_host::{Entries, FETCHED, STAGING_GRACE};

use crate::staging::StagingPurpose;

// Whether a fetched copy is a worker's, which its sweep removes once nothing
// names it, or a controller's, which stays until its record is removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    Sweep,

    Keep,
}

// Removes the staging that failed transfers left in directory
// once STAGING_GRACE has passed since it was made.
pub fn sweep_staging(directory: &Path) -> Result<()> {
    let Some(entries) = fs::read_dir(directory).ignore_not_found()? else {
        return Ok(());
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let staged = name
            .to_string_lossy()
            .strip_prefix('.')
            .and_then(|name| name.rsplit_once('.'))
            .is_some_and(|(_, purpose)| {
                // An import's staging is not swept: a long import writes into
                // it without touching the directory's time.
                [StagingPurpose::Fetch, StagingPurpose::Receive]
                    .iter()
                    .any(|kind| kind.as_str() == purpose)
            });
        if staged && capsid_host::older_than(&entry.path(), STAGING_GRACE)? {
            fs::remove_dir_all(entry.path()).ignore_not_found()?;
        }
    }
    Ok(())
}

// Removes the fetched copies in directory that referenced does not name once
// STAGING_GRACE has passed since the fetch, and the staging a failed transfer
// left.
pub fn sweep_fetched<Id>(directory: &Path, referenced: &BTreeSet<Id>) -> Result<usize>
where
    Id: FromStr + Ord,
{
    sweep_staging(directory)?;
    let mut removed = 0;
    for (id, path) in capsid_host::named_entries::<Id>(directory, Entries::Skip)? {
        let marker = path.join(FETCHED);
        if referenced.contains(&id)
            || !marker.is_file()
            || !capsid_host::older_than(&marker, STAGING_GRACE)?
        {
            continue;
        }

        fs::remove_dir_all(&path).ignore_not_found()?;
        removed += 1;
    }
    Ok(removed)
}
