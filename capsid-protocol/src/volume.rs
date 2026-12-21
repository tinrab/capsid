use std::{collections::BTreeSet, fmt};

use capsid_core::is_default;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::Zeroize;

use crate::{Error, Result, path};

pub const MAX_MOUNTS: usize = 8;

// Volumes and the dataset versions a VM reads, each on a drive of its own.
const MAX_DEVICES: usize = 16;

const RESERVED: [&str; 3] = ["/dev", "/proc", "/sys"];

// Where a container runtime binds what the agent assembles, beside the
// agent's own directories.
const HIDDEN: &str = "/.capsid/";

// A volume with quotas holds many small files of many users.
const QUOTA_BYTES_PER_INODE: u32 = 16_384;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub device: u8,

    pub target: String,

    pub read_only: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encryption: Option<Encryption>,
}

// How the agent opens an encrypted volume, and formats it while its drive
// is blank.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Encryption {
    // Both halves of the AES-XTS key.
    #[serde(with = "capsid_core::encoding")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub key: Vec<u8>,

    pub format: Format,
}

// A key, so its `Debug` leaves it out.
impl fmt::Debug for Encryption {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Encryption")
            .field("format", &self.format)
            .finish_non_exhaustive()
    }
}

impl Drop for Encryption {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

// The ext4 filesystem of a disk, the same whether the host or the agent
// formats it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Format {
    pub uid: u32,

    pub gid: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uuid: Option<Uuid>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub quota: bool,

    // One inode for this many bytes, for a disk of many small files; mke2fs
    // picks by the disk's size when not set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_per_inode: Option<u32>,
}

impl Format {
    pub fn root() -> Self {
        Self {
            uid: 0,
            gid: 0,
            uuid: None,
            quota: false,
            bytes_per_inode: None,
        }
    }

    // The options of `mke2fs -t ext4`, before the device.
    pub fn arguments(&self) -> Vec<String> {
        let mut arguments = vec!["-q".to_owned(), "-F".to_owned()];
        if let Some(uuid) = self.uuid {
            arguments.extend(["-U".to_owned(), uuid.to_string()]);
        }

        let mut extended = format!(
            "root_owner={}:{},lazy_itable_init=0,lazy_journal_init=0,nodiscard",
            self.uid, self.gid
        );
        if self.quota {
            extended.push_str(",quotatype=usrquota");
            arguments.extend(["-O", "quota", "-m", "10"].map(str::to_owned));
        }

        let default_ratio = self.quota.then_some(QUOTA_BYTES_PER_INODE);
        if let Some(ratio) = self.bytes_per_inode.or(default_ratio) {
            arguments.extend(["-i".to_owned(), ratio.to_string()]);
        }

        arguments.extend(["-E".to_owned(), extended]);
        arguments
    }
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

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_quota_volume_is_formatted_with_quotas_and_its_own_inode_ratio() {
        let uuid = Uuid::new_v4();
        let format = Format {
            uid: 1000,
            gid: 100,
            uuid: Some(uuid),
            quota: true,
            bytes_per_inode: None,
        };
        assert_eq!(
            format.arguments(),
            [
                "-q",
                "-F",
                "-U",
                &uuid.to_string(),
                "-O",
                "quota",
                "-m",
                "10",
                "-i",
                "16384",
                "-E",
                "root_owner=1000:100,lazy_itable_init=0,lazy_journal_init=0,nodiscard,quotatype=usrquota",
            ]
        );
        assert_eq!(
            Format::root().arguments(),
            [
                "-q",
                "-F",
                "-E",
                "root_owner=0:0,lazy_itable_init=0,lazy_journal_init=0,nodiscard"
            ]
        );
    }

    #[test]
    fn test_a_mount_carries_its_key_but_never_shows_it() -> Result {
        let mount = Mount {
            device: 0,
            target: "/data".into(),
            read_only: false,
            encryption: Some(Encryption {
                key: vec![0xab; 64],
                format: Format::root(),
            }),
        };
        let parsed: Mount = serde_json::from_str(&serde_json::to_string(&mount)?)?;
        assert_eq!(parsed, mount);
        assert!(!format!("{mount:?}").contains("171"));
        Ok(())
    }
}
