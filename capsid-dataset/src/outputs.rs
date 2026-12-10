use std::{collections::BTreeSet, fs, path::Path, time::Duration};

use capsid_core::{IgnoreNotFound, files, units::DAY_MS};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{AttemptId, DatasetId, InstanceId, ProjectId, dataset::Manifest};
use serde::{Deserialize, Serialize};

use crate::{
    Key,
    cache::limit,
    files::{adopt, read_manifest},
    scan,
};

// How long a project may refuse a version, such as because it is full.
const PUBLISH_GRACE: Duration = Duration::from_millis(DAY_MS);

// A new version that a sandbox wrote, kept on its worker until a controller has
// it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub dataset: DatasetId,

    pub key: Key,

    // Set once the sandbox ended well; only then is the version published.
    pub wanted: bool,
}

impl Output {
    fn name(&self) -> String {
        format!("{}-{}.json", self.attempt, self.dataset)
    }
}

// Keeps what a sandbox wrote in `directory`, which is about to be unmounted. It
// wrote at most `most` bytes, unless its files have holes.
pub fn collect(
    root: &StateRoot,
    directory: &Path,
    instance: InstanceId,
    attempt: AttemptId,
    dataset: DatasetId,
    project: ProjectId,
    most: u64,
) -> Result<()> {
    let scanned = scan(directory, most)?;
    let mut waiting = scanned.manifest.bytes();
    for output in outputs(root)? {
        waiting =
            waiting.saturating_add(Manifest::decode(&read_manifest(root, &output.key)?)?.bytes());
    }

    // Nothing can evict these, so they leave room for what sandboxes read.
    if waiting > limit(root, None)? / 2 {
        return Err(Error::quota_exceeded(
            "too many new versions wait on this worker to be published",
        ));
    }

    let output = Output {
        instance,
        attempt,
        dataset,
        key: adopt(root, project, &scanned)?,
        wanted: false,
    };
    files::private_directory(&root.dataset_outputs())?;
    capsid_host::atomic_json(&root.dataset_outputs().join(output.name()), &output)?;
    Ok(())
}

pub fn outputs(root: &StateRoot) -> Result<Vec<Output>> {
    let Some(entries) = fs::read_dir(root.dataset_outputs()).ignore_not_found()? else {
        return Ok(Vec::new());
    };
    let mut outputs = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "json")
            && let Some(output) = capsid_host::read_json_optional(&path)?
        {
            outputs.push(output);
        }
    }
    Ok(outputs)
}

// Says how the attempt ended: what it wrote is published or dropped.
pub fn settle(root: &StateRoot, attempt: AttemptId, succeeded: bool) -> Result<()> {
    for mut output in outputs(root)? {
        if output.attempt != attempt || output.wanted {
            continue;
        }

        if succeeded {
            output.wanted = true;
            capsid_host::atomic_json(&root.dataset_outputs().join(output.name()), &output)?;
        } else {
            discard(root, &output)?;
        }
    }
    Ok(())
}

// Forgets an output that was published, or that nobody wants.
pub fn discard(root: &StateRoot, output: &Output) -> Result<()> {
    fs::remove_file(root.dataset_outputs().join(output.name())).ignore_not_found()?;
    Ok(())
}

// Whether the version was refused for so long that it should go.
pub fn expired(root: &StateRoot, output: &Output) -> Result<bool> {
    Ok(capsid_host::older_than(
        &root.dataset_outputs().join(output.name()),
        PUBLISH_GRACE,
    )?)
}

// Drops what attempts left that this worker no longer knows.
pub fn retain(root: &StateRoot, attempts: &BTreeSet<AttemptId>) -> Result<()> {
    for output in outputs(root)? {
        if !output.wanted && !attempts.contains(&output.attempt) {
            discard(root, &output)?;
        }
    }
    Ok(())
}
