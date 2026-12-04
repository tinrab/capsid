use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    str::FromStr,
    time::{Duration, SystemTime},
};

use capsid_error::Result;
use capsid_host::IgnoreNotFound;

use crate::staging::Purpose;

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

// Removes the fetched copies in directory that referenced does not name once
// SWEEP_GRACE has passed since the fetch, and the staging that a failed
// transfer left. hold guards a copy while it is removed, or answers None when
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
    let mut removed = 0;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') {
            let staged = name.rsplit_once('.').is_some_and(|(_, purpose)| {
                purpose == Purpose::Fetch.as_str() || purpose == Purpose::Receive.as_str()
            });
            if staged && old(&entry.path())? {
                fs::remove_dir_all(entry.path()).ignore_not_found()?;
            }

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
