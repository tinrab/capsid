use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{Error, Result, path};

pub const MAX_MOUNTS: usize = 8;

// Volumes and the dataset versions a VM reads, each on a drive of its own.
const MAX_DEVICES: usize = 16;

const RESERVED: [&str; 3] = ["/dev", "/proc", "/sys"];

// Where a container runtime binds what the agent assembles, beside the
// agent's own directories.
const HIDDEN: &str = "/.capsid/";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub device: u8,

    pub target: String,

    pub read_only: bool,
}

pub fn validate_targets<'a>(targets: impl IntoIterator<Item = &'a str>) -> Result<()> {
    distinct(targets, MAX_MOUNTS)
}

fn distinct<'a>(targets: impl IntoIterator<Item = &'a str>, most: usize) -> Result<()> {
    let mut selected = BTreeSet::<&str>::new();
    for target in targets {
        if !path::is_guest_target(target, &RESERVED) {
            return Err(Error::invalid("invalid or reserved guest volume target"));
        }

        if selected.len() == most || selected.iter().any(|old| path::overlap(old, target)) {
            return Err(Error::invalid(format!(
                "a guest takes at most {most} distinct, non-overlapping mount targets"
            )));
        }

        selected.insert(target);
    }
    Ok(())
}

// A writable view of a dataset version: the version below, and what the
// application changes above it, kept on the private disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Overlay {
    pub lower: Lower,

    pub target: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Lower {
    // A VM's drive, which the agent mounts out of the application's view.
    Drive(u8),

    // A directory the runtime bound out of the application's view.
    Bound(String),
}

// A directory the runtime bound out of the application's view, which the
// agent binds at `target` once the overlays are in place.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Bind {
    pub source: String,

    pub target: String,
}

// What the agent mounts before the application starts: volumes and read
// datasets on drives, overlays of writable datasets, binds into them, and the
// directories where the application writes new versions of datasets.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Layout {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<Mount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlays: Vec<Overlay>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub binds: Vec<Bind>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outputs: Vec<String>,
}

impl Layout {
    pub fn is_empty(&self) -> bool {
        self.mounts.is_empty()
            && self.overlays.is_empty()
            && self.binds.is_empty()
            && self.outputs.is_empty()
    }

    // Drives and overlays apart from each other; binds and outputs apart from
    // those and each other, except inside an overlay.
    pub fn validate(&self) -> Result<()> {
        let mounted: Vec<&str> = self
            .mounts
            .iter()
            .map(|mount| mount.target.as_str())
            .chain(self.overlays.iter().map(|overlay| overlay.target.as_str()))
            .collect();
        distinct(mounted.iter().copied(), MAX_DEVICES + MAX_MOUNTS)?;
        let inside = |target: &str| {
            self.overlays
                .iter()
                .any(|overlay| overlay.target != target && path::within(&overlay.target, target))
        };
        let placed: Vec<&str> = self
            .binds
            .iter()
            .map(|bind| bind.target.as_str())
            .chain(self.outputs.iter().map(String::as_str))
            .collect();
        for (index, target) in placed.iter().enumerate() {
            let apart = mounted
                .iter()
                .chain(&placed[..index])
                .all(|other| !path::overlap(other, target));
            if !path::is_guest_target(target, &RESERVED) || !(apart || inside(target)) {
                return Err(Error::invalid(format!(
                    "mount target {target} is reserved or overlaps another mount"
                )));
            }
        }

        let mut devices = BTreeSet::new();
        let drives =
            self.mounts
                .iter()
                .map(|mount| mount.device)
                .chain(
                    self.overlays
                        .iter()
                        .filter_map(|overlay| match overlay.lower {
                            Lower::Drive(device) => Some(device),
                            Lower::Bound(_) => None,
                        }),
                );
        for device in drives {
            if usize::from(device) >= MAX_DEVICES || !devices.insert(device) {
                return Err(Error::invalid("invalid or duplicate attached block device"));
            }
        }

        let hidden = self
            .overlays
            .iter()
            .filter_map(|overlay| match &overlay.lower {
                Lower::Bound(path) => Some(path.as_str()),
                Lower::Drive(_) => None,
            })
            .chain(self.binds.iter().map(|bind| bind.source.as_str()));
        for source in hidden {
            if !source.starts_with(HIDDEN) || source.split('/').any(|part| part == "..") {
                return Err(Error::invalid(format!(
                    "{source} is not a directory the runtime bound for the agent"
                )));
            }
        }
        Ok(())
    }
}

// Where a container runtime binds the writable dataset at `index` of an
// instance's mounts, for the agent's overlay.
pub fn hidden_lower(index: usize) -> String {
    format!("{HIDDEN}datasets/{index}")
}

// Where a container runtime binds the new version at `index` that is written
// inside a writable one, for the agent to bind into the overlay.
pub fn hidden_output(index: usize) -> String {
    format!("{HIDDEN}outputs/{index}")
}
