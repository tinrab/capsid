use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
};

use capsid_core::{
    is_default,
    units::{MIB, TIB, bytes_usize},
};
use capsid_protocol::{ContentDigest, path};
use serde::{Deserialize, Serialize};

use crate::{
    DatasetId, NAME, Name, ProjectId, RequestId, Validate,
    access::Principal,
    error::{Error, Result},
    time::UnixMillis,
};

pub(crate) const MAX_DATASETS: u64 = 4_096;

pub const MAX_MOUNTS: usize = 8;

pub const MAX_VERSIONS: u64 = 1_000;

pub const MAX_ENTRIES: usize = 20_000;

// A manifest with the most entries and paths of usual length.
pub const MAX_MANIFEST_BYTES: usize = bytes_usize(16 * MIB);

pub const MAX_FILE_BYTES: u64 = TIB;

// What one request of an upload carries of a file.
pub const CHUNK_BYTES: u64 = 8 * MIB;

const MAX_PATH_BYTES: usize = 1_024;

const NEWEST: &str = "newest";

const NEW: &str = "new";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Entry {
    Directory,

    File {
        digest: ContentDigest,

        bytes: u64,

        #[serde(default, skip_serializing_if = "is_default")]
        executable: bool,
    },

    // A link to another entry of the version, relative to its own directory.
    Link {
        target: String,
    },
}

// The files of a version by their path, each after its directory.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub entries: BTreeMap<String, Entry>,
}

impl Manifest {
    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(Error::invalid("the list of a dataset's files is too long"));
        }

        let manifest: Self = serde_json::from_slice(bytes)?;
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn digest(&self) -> Result<ContentDigest> {
        Ok(ContentDigest::of(&self.encode()?))
    }

    // Each content once, with its size.
    pub fn objects(&self) -> BTreeMap<&ContentDigest, u64> {
        self.entries
            .values()
            .filter_map(|entry| match entry {
                Entry::File { digest, bytes, .. } => Some((digest, *bytes)),
                Entry::Directory | Entry::Link { .. } => None,
            })
            .collect()
    }

    pub fn bytes(&self) -> u64 {
        self.objects().values().sum()
    }

    pub fn files(&self) -> u64 {
        self.entries
            .values()
            .map(|entry| u64::from(matches!(entry, Entry::File { .. })))
            .sum()
    }
}

impl Validate for Manifest {
    fn validate(&self) -> Result<()> {
        if self.entries.is_empty() || self.entries.len() > MAX_ENTRIES {
            return Err(Error::invalid(format!(
                "a version of a dataset has 1 to {MAX_ENTRIES} files and directories"
            )));
        }

        let mut sizes = BTreeMap::new();
        for (name, entry) in &self.entries {
            let valid = name.len() <= MAX_PATH_BYTES
                && !name.chars().any(char::is_control)
                && name
                    .split('/')
                    .all(|component| path::is_component(component.as_bytes()));
            if !valid {
                return Err(Error::invalid(format!(
                    "a dataset cannot hold a file named {name:?}"
                )));
            }

            if let Some((parent, _)) = name.rsplit_once('/')
                && self.entries.get(parent) != Some(&Entry::Directory)
            {
                return Err(Error::invalid(format!("{name} is in no listed directory")));
            }

            match entry {
                Entry::Directory => {}
                Entry::File { digest, bytes, .. } => {
                    if *bytes > MAX_FILE_BYTES {
                        return Err(Error::invalid(format!(
                            "{name} is larger than {MAX_FILE_BYTES} bytes"
                        )));
                    }
                    if *sizes.entry(digest).or_insert(*bytes) != *bytes {
                        return Err(Error::invalid("one content has two sizes"));
                    }
                }
                Entry::Link { target } => {
                    let found = resolve(name, target)
                        .is_some_and(|path| path.is_empty() || self.entries.contains_key(&path));
                    if target.len() > MAX_PATH_BYTES || !found {
                        return Err(Error::invalid(format!(
                            "{name} links to {target}, which is not in the dataset"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

// Where a link leads, or `None` outside the dataset.
fn resolve(link: &str, target: &str) -> Option<String> {
    if target.is_empty() || target.starts_with('/') {
        return None;
    }

    let mut path: Vec<&str> = link.split('/').collect();
    path.pop();
    for component in target.split('/') {
        match component {
            "" | "." => {}
            ".." => {
                path.pop()?;
            }
            component => path.push(component),
        }
    }
    Some(path.join("/"))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Dataset {
    pub id: DatasetId,

    pub project: ProjectId,

    pub name: Name,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub created_at: UnixMillis,

    // Lets the projects below mount it. Its own project pays.
    #[serde(default, skip_serializing_if = "is_default")]
    pub shared: bool,

    // The number of the newest version, also of one that was removed.
    pub newest: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Version {
    pub dataset: DatasetId,

    pub project: ProjectId,

    pub number: u32,

    pub manifest: ContentDigest,

    pub files: u64,

    pub bytes: u64,

    pub created_at: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub dataset: Dataset,

    // The newest first.
    pub versions: Vec<Version>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub name: Name,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareRequest {
    pub shared: bool,
}

// Removes one version, or the dataset with all of them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
}

// A file that the controller does not have, or only up to `offset`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Missing {
    pub digest: ContentDigest,

    pub bytes: u64,

    pub offset: u64,
}

// A piece of a version's manifest, or of one of its files, that a client reads
// from `offset`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Piece {
    pub manifest: ContentDigest,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<ContentDigest>,

    pub offset: u64,
}

// Publishes a version whose files were all uploaded.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PublishRequest {
    pub request_id: RequestId,

    pub manifest: Manifest,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "WrittenVersion", into = "WrittenVersion")]
pub enum Selected {
    // The newest when the sandbox is created, or the revision deployed.
    #[default]
    Newest,

    Version(u32),

    // A new one, which the sandbox writes and which is published when it ends
    // well.
    New,
}

// `version = 3` or `version = "new"` in a manifest.
#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
enum WrittenVersion {
    Number(u32),

    Word(String),
}

impl TryFrom<WrittenVersion> for Selected {
    type Error = Error;

    fn try_from(written: WrittenVersion) -> Result<Self> {
        match written {
            WrittenVersion::Number(number) => Ok(Self::Version(number)),
            WrittenVersion::Word(word) if word == NEW => Ok(Self::New),
            WrittenVersion::Word(word) if word == NEWEST => Ok(Self::Newest),
            WrittenVersion::Word(_) => Err(Error::invalid(
                "a dataset's version is a number, `newest`, or `new`",
            )),
        }
    }
}

impl From<Selected> for WrittenVersion {
    fn from(selected: Selected) -> Self {
        match selected {
            Selected::Newest => Self::Word(NEWEST.to_owned()),
            Selected::Version(number) => Self::Number(number),
            Selected::New => Self::Word(NEW.to_owned()),
        }
    }
}

// What a mount stands for, as the controller found it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Pinned {
    pub dataset: DatasetId,

    pub project: ProjectId,

    // Absent for a new version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<Content>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "DatasetContent"))]
#[serde(deny_unknown_fields)]
pub struct Content {
    pub number: u32,

    pub manifest: ContentDigest,

    pub mib: u64,
}

// Written `NAME=/target`, `NAME:VERSION=/target`, or `NAME:new=/target`;
// `:rw` after the target makes a version writable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "DatasetMount"))]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub dataset: Name,

    #[serde(default, skip_serializing_if = "is_default")]
    pub version: Selected,

    pub target: String,

    // The version at the target takes writes, which stay with the instance
    // and change no version.
    #[serde(default, skip_serializing_if = "is_default")]
    pub writable: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned: Option<Pinned>,
}

impl Mount {
    pub fn writes(&self) -> bool {
        self.version == Selected::New
    }

    // Whether `target` lies inside a writable version of `mounts`, where a new
    // version may be written.
    fn inside_writable(mounts: &[Self], target: &str) -> bool {
        mounts.iter().any(|mount| {
            mount.writable && mount.target != target && path::within(&mount.target, target)
        })
    }

    // Whether runsc binds the mount out of view, for the agent to assemble: a
    // writable version, or a new one inside a writable version.
    pub fn hidden(&self, mounts: &[Self]) -> bool {
        self.writable || (self.writes() && Self::inside_writable(mounts, &self.target))
    }

    pub fn content(&self) -> Option<(ProjectId, &Content)> {
        let pinned = self.pinned.as_ref()?;
        Some((pinned.project, pinned.content.as_ref()?))
    }

    pub fn validate_all<'a>(
        mounts: &'a [Self],
        others: impl IntoIterator<Item = &'a str>,
    ) -> Result<()> {
        if mounts.len() > MAX_MOUNTS {
            return Err(Error::invalid(format!(
                "an instance takes at most {MAX_MOUNTS} datasets"
            )));
        }

        let mut targets: Vec<&str> = others.into_iter().collect();
        // New versions inside writable ones overlap those, but not each other.
        let mut nested_targets: Vec<&str> = Vec::new();
        let mut written = BTreeSet::new();
        for mount in mounts {
            if !path::is_guest_target(&mount.target) {
                return Err(Error::invalid("invalid or reserved dataset target"));
            }

            if mount.writable && mount.writes() {
                return Err(Error::invalid(
                    "a new version is writable already; `:rw` takes an existing one",
                ));
            }

            let nested = mount.writes() && Self::inside_writable(mounts, &mount.target);
            let overlapped = if nested { &nested_targets } else { &targets };
            if overlapped
                .iter()
                .any(|other| path::overlap(other, &mount.target))
            {
                return Err(Error::invalid(format!(
                    "dataset target {} overlaps another mount",
                    mount.target
                )));
            }

            if mount.writes() && !written.insert(&mount.dataset) {
                return Err(Error::invalid(
                    "an instance writes one new version of a dataset",
                ));
            }

            if nested {
                nested_targets.push(&mount.target);
            } else {
                targets.push(&mount.target);
            }
        }
        Ok(())
    }
}

impl FromStr for Mount {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (source, target) = value
            .split_once('=')
            .ok_or_else(|| Error::invalid("use --dataset NAME[:VERSION|:new]=/target[:rw]"))?;
        let (target, writable) = match target.strip_suffix(":rw") {
            Some(target) => (target, true),
            None => (target, false),
        };
        let (name, version) = match source.split_once(':') {
            None => (source, Selected::Newest),
            Some((name, NEW)) => (name, Selected::New),
            Some((name, number)) => {
                let number = number.parse().map_err(|error| {
                    Error::invalid("a dataset's version is a number or `new`").with_source(error)
                })?;
                (name, Selected::Version(number))
            }
        };
        NAME.validate(name)?;
        Ok(Self {
            dataset: name.parse()?,
            version,
            target: target.to_owned(),
            writable,
            pinned: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn manifest(entries: &[(&str, Entry)]) -> Manifest {
        Manifest {
            entries: entries
                .iter()
                .map(|(path, entry)| ((*path).to_owned(), entry.clone()))
                .collect(),
        }
    }

    fn file(content: &[u8]) -> Entry {
        Entry::File {
            digest: ContentDigest::of(content),
            bytes: capsid_core::len_u64(content.len()),
            executable: false,
        }
    }

    fn link(target: &str) -> Entry {
        Entry::Link {
            target: target.to_owned(),
        }
    }

    #[test]
    fn test_links_stay_inside_the_version() {
        let with = |target: &str| {
            manifest(&[
                ("blobs", Entry::Directory),
                ("blobs/a", file(b"a")),
                ("snapshot", Entry::Directory),
                ("snapshot/model", link(target)),
            ])
            .validate()
        };
        assert!(with("../blobs/a").is_ok());
        assert!(with("../blobs/./a").is_ok());
        for target in ["../../etc/passwd", "/etc/passwd", "../blobs/b", "", "../.."] {
            assert!(with(target).is_err(), "{target}");
        }
    }

    #[test]
    fn test_paths_are_plain_and_have_a_directory() {
        for path in ["../a", "/a", "a//b", "a/../b", ".", "a\nb", "missing/a"] {
            assert!(
                manifest(&[(path, file(b"a"))]).validate().is_err(),
                "{path}"
            );
        }
        assert!(manifest(&[]).validate().is_err());
        assert!(
            manifest(&[("a", file(b"a")), ("b", file(b"a"))])
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn test_equal_files_count_once() {
        let twice = manifest(&[("a", file(b"same")), ("b", file(b"same"))]);
        assert_eq!((twice.files(), twice.bytes()), (2, 4));
    }

    #[test]
    fn test_mounts_name_a_version_and_do_not_overlap() -> Result {
        let mount: Mount = "weights:3=/models/llama".parse()?;
        assert_eq!(mount.version, Selected::Version(3));
        assert_eq!("weights=/m".parse::<Mount>()?.version, Selected::Newest);
        assert!("weights:new=/m".parse::<Mount>()?.writes());
        assert!("weights:latest=/m".parse::<Mount>().is_err());
        assert!("weights".parse::<Mount>().is_err());
        for (written, version) in [("3", Selected::Version(3)), ("\"new\"", Selected::New)] {
            assert_eq!(serde_json::from_str::<Selected>(written)?, version);
            assert_eq!(serde_json::to_string(&version)?, written);
        }
        let mounts = ["a=/m".parse()?, "b=/m/inner".parse()?];
        assert!(Mount::validate_all(&mounts, []).is_err());
        assert!(Mount::validate_all(&mounts[..1], ["/m"]).is_err());
        assert!(Mount::validate_all(&mounts[..1], ["/data"]).is_ok());
        assert!(Mount::validate_all(&["a=/proc/x".parse()?], []).is_err());
        Ok(())
    }

    #[test]
    fn test_new_versions_inside_a_writable_one_do_not_overlap_each_other() -> Result {
        let writable: Mount = "a=/work:rw".parse()?;
        let nested = [
            writable.clone(),
            "b:new=/work/out".parse()?,
            "c:new=/work/logs".parse()?,
        ];
        Mount::validate_all(&nested, [])?;
        assert!(nested[1].hidden(&nested));
        assert!(writable.hidden(&nested));
        for target in ["/work/out", "/work/out/inner"] {
            let mounts = [
                writable.clone(),
                "b:new=/work/out".parse()?,
                format!("c:new={target}").parse()?,
            ];
            assert!(Mount::validate_all(&mounts, []).is_err(), "{target}");
        }
        assert!(!"b:new=/work".parse::<Mount>()?.hidden(&nested));
        Ok(())
    }
}
