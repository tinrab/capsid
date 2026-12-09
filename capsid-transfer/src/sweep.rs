use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    str::FromStr,
    time::{Duration, SystemTime},
};

use capsid_core::IgnoreNotFound;
use capsid_error::Result;

use crate::staging::StagingPurpose;

// A copy a worker fetched is removed this long after nothing names it.
pub const SWEEP_GRACE: Duration = Duration::from_secs(10 * 60);

// Marks a directory that a worker fetched from its controller, which only the
// worker's sweep may remove.
pub const FETCHED: &str = "fetched";

// Whether a fetched copy is a worker's, which its sweep removes once nothing
// names it, or a controller's, which stays until its record is removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    Sweep,

    Keep,
}

// Removes the staging that failed transfers and imports left in directory
// once SWEEP_GRACE has passed since it was made.
pub fn sweep_staging(directory: &Path) -> Result<()> {
    let Some(entries) = fs::read_dir(directory).ignore_not_found()? else {
        return Ok(());
    };
    let now = SystemTime::now();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let staged = name
            .to_string_lossy()
            .strip_prefix('.')
            .is_some_and(|name| {
                name.rsplit_once('.').is_some_and(|(_, purpose)| {
                    [
                        StagingPurpose::Fetch,
                        StagingPurpose::Receive,
                        StagingPurpose::Import,
                    ]
                    .iter()
                    .any(|kind| kind.as_str() == purpose)
                })
            });
        if !staged {
            continue;
        }

        let age = now
            .duration_since(fs::symlink_metadata(entry.path())?.modified()?)
            .unwrap_or_default();
        if age >= SWEEP_GRACE {
            fs::remove_dir_all(entry.path()).ignore_not_found()?;
        }
    }
    Ok(())
}

// Removes the fetched copies in directory that referenced does not name once
// SWEEP_GRACE has passed since the fetch, and the staging a failed transfer
// left. hold guards a copy while it is removed, or answers None when
// something uses it.
pub fn sweep_fetched<Id, Guard>(
    directory: &Path,
    referenced: &BTreeSet<Id>,
    mut hold: impl FnMut(Id) -> Result<Option<Guard>>,
) -> Result<usize>
where
    Id: FromStr + Ord,
{
    let Some(entries) = fs::read_dir(directory).ignore_not_found()? else {
        return Ok(0);
    };
    let now = SystemTime::now();
    let old = |path: &Path| -> Result<bool> {
        Ok(now
            .duration_since(fs::symlink_metadata(path)?.modified()?)
            .unwrap_or_default()
            >= SWEEP_GRACE)
    };
    sweep_staging(directory)?;
    let mut removed = 0;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') {
            continue;
        }

        let Ok(id) = name.parse::<Id>() else {
            continue;
        };
        let marker = entry.path().join(FETCHED);
        if referenced.contains(&id) || !marker.is_file() || !old(&marker)? {
            continue;
        }

        let Some(_guard) = hold(id)? else {
            continue;
        };
        fs::remove_dir_all(entry.path()).ignore_not_found()?;
        removed += 1;
    }
    Ok(removed)
}
