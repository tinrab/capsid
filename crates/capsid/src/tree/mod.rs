pub(crate) mod docker_ignore;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::{self, File},
    io::{self, Write as _},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};

use capsid_client::Client;
use capsid_core::{
    IgnoreNotFound as _, files,
    units::{MIB, SECOND_MS, SECOND_NANOS},
};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, Selector,
    dataset::{Entry, MAX_ENTRIES, Manifest, Version},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use ignore::{WalkBuilder, overrides::OverrideBuilder};
use serde::{Deserialize, Serialize};
use tokio::task;

use self::docker_ignore::DockerIgnore;
use crate::{
    dataset::{ensure, publish, send_file},
    home::cache_directory,
    output::Output,
};

// What a snapshot leaves out besides the ignore files: the repository itself.
const GIT: &str = ".git";

// How many directories a tree over the limits names.
const LARGEST: usize = 8;

const INDEX_VERSION: u32 = 2;

// A directory on this machine whose files sandboxes get, as versions of a
// dataset.
pub(crate) struct Source {
    pub(crate) root: PathBuf,

    pub(crate) selection: Selection,

    pub(crate) dataset: Selector,
}

// The ignore files that a snapshot goes by.
#[derive(Clone, Default)]
pub(crate) enum Rules {
    // `.gitignore` and `.ignore`, which any directory may have. The repository
    // itself stays behind too.
    #[default]
    Git,

    Docker(DockerIgnore),
}

impl Rules {
    // What to leave out of a tree that is too large.
    fn advice(&self) -> &'static str {
        match self {
            Self::Git => {
                "leave out what runs don't need, with .gitignore, [sync] exclude, or --only"
            }
            Self::Docker(_) => "leave out what the build doesn't need, with .dockerignore",
        }
    }
}

// What a snapshot takes of a tree, besides what the ignore files leave out.
#[derive(Clone, Default)]
pub(crate) struct Selection {
    pub(crate) rules: Rules,

    // gitignore patterns of what stays behind.
    pub(crate) exclude: Vec<String>,

    // Paths of the tree, of which only these are taken when there are any.
    pub(crate) only: Vec<String>,

    // A path that stays behind: where the results go.
    pub(crate) output: Option<String>,
}

impl Selection {
    // Whether the walk goes on to the path, though a directory may turn out to
    // have nothing to take.
    fn takes(&self, relative: &Path) -> bool {
        let ignored = match &self.rules {
            Rules::Git => relative.file_name().is_some_and(|name| name == GIT),
            Rules::Docker(ignore) => relative
                .to_str()
                .is_some_and(|path| ignore.excludes(path) && !ignore.keeps_below(path)),
        };
        let is_output = self
            .output
            .as_ref()
            .is_some_and(|output| relative == Path::new(output));
        let chosen = self.only.is_empty()
            || self.only.iter().any(|path| {
                let path = Path::new(path);
                relative.starts_with(path) || path.starts_with(relative)
            });
        chosen && !is_output && !ignored
    }
}

// The files and directories of a working tree, and where each content is.
struct Tree {
    manifest: Manifest,

    sources: BTreeMap<ContentDigest, PathBuf>,
}

// A file as the index last saw it: when its stamp is the same, its digest is
// too.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Seen {
    stamp: Stamp,

    digest: ContentDigest,
}

// What changes with a file's contents, without reading them.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stamp {
    bytes: u64,

    modified_ns: i128,

    // A tool can put the modification time back, but not this one.
    changed_ns: i128,

    inode: u64,
}

impl Stamp {
    fn of(metadata: &fs::Metadata) -> Self {
        Self {
            bytes: metadata.len(),
            modified_ns: nanoseconds(metadata.mtime(), metadata.mtime_nsec()),
            changed_ns: nanoseconds(metadata.ctime(), metadata.ctime_nsec()),
            inode: metadata.ino(),
        }
    }

    // Another change in the same tick of the file system's clock would leave
    // the stamp as it is, so the index keeps no file this recent.
    fn settled(&self, now: UnixMillis) -> bool {
        let now = i128::from(now.as_ms()) * i128::from(SECOND_NANOS / SECOND_MS);
        self.changed_ns + i128::from(SECOND_NANOS) < now
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    version: u32,

    files: HashMap<String, Seen>,
}

struct Listed {
    relative: String,

    path: PathBuf,

    kind: Kind,
}

enum Kind {
    Directory,

    File(fs::Metadata),

    Link(String),
}

// Publishes the tree as the next version of its dataset, sending only the
// files the project lacks.
pub(crate) async fn take(client: &Client, source: &Source, output: Output) -> Result<Version> {
    let root = source.root.clone();
    let selection = source.selection.clone();
    let tree = task::spawn_blocking(move || walk(&root, &selection, index_path(&root).as_deref()))
        .await??;
    let selector = &source.dataset;
    ensure(client, selector).await?;
    output.progress(format_args!(
        "snapshot: {} entries of {}, {} MiB",
        tree.manifest.entries.len(),
        source.root.display(),
        tree.manifest.bytes().div_ceil(MIB)
    ));
    let version = publish(
        client,
        selector,
        tree.manifest,
        RequestId::new(),
        async |missing| {
            let path = tree
                .sources
                .get(&missing.digest)
                .ok_or_else(|| Error::internal("the controller asks for an unknown file"))?;
            send_file(client, selector, path, missing).await
        },
    )
    .await?;
    output.progress(format_args!("snapshot: {selector}:{}", version.number));
    Ok(version)
}

// The tree below `root`, without `.git`, what the ignore files name, and what
// `selection` leaves out. Symlinks stay links; a link that leads out of the
// tree, or to something left out, is left out too, with a warning. A file that
// has not changed since the walk that saved `index_path` keeps the digest it
// had, and one that goes away during the walk is left out.
fn walk(root: &Path, selection: &Selection, index_path: Option<&Path>) -> Result<Tree> {
    let started = UnixMillis::now();
    let listed = list(root, selection)?;
    check_limits(&listed, selection.rules.advice())?;
    let mut index = index_path
        .and_then(|path| fs::read(path).ok())
        .and_then(|bytes| serde_json::from_slice::<Index>(&bytes).ok())
        .filter(|index| index.version == INDEX_VERSION)
        .unwrap_or_default();
    let mut seen = HashMap::with_capacity(index.files.len());
    let mut tree = Tree {
        manifest: Manifest::default(),
        sources: BTreeMap::new(),
    };
    let mut links = Vec::new();
    for item in listed {
        let entry = match item.kind {
            Kind::Directory => Entry::Directory,
            Kind::Link(target) => {
                links.push((item.relative, target));
                continue;
            }
            Kind::File(metadata) => {
                let stamp = Stamp::of(&metadata);
                let known = index.files.remove(&item.relative);
                let Some(digest) = digest(&item.path, &stamp, known)? else {
                    continue;
                };
                if stamp.settled(started) {
                    let digest = digest.clone();
                    seen.insert(item.relative.clone(), Seen { stamp, digest });
                }

                tree.sources.entry(digest.clone()).or_insert(item.path);
                Entry::File {
                    digest,
                    bytes: metadata.len(),
                    executable: metadata.permissions().mode() & 0o111 != 0,
                }
            }
        };
        tree.manifest.entries.insert(item.relative, entry);
    }

    // A link may lead to another link, so links are kept until no more are.
    let mut pending = links;
    loop {
        let before = pending.len();
        let mut left = Vec::new();
        for (name, target) in pending {
            let found = resolve(&name, &target)
                .is_some_and(|path| path.is_empty() || tree.manifest.entries.contains_key(&path));
            if found {
                tree.manifest.entries.insert(name, Entry::Link { target });
            } else {
                left.push((name, target));
            }
        }

        pending = left;
        if pending.len() == before {
            break;
        }
    }

    if !pending.is_empty() {
        eprintln!(
            "snapshot: {} links lead out of the tree and stay behind, such as {}",
            pending.len(),
            pending[0].0
        );
    }

    if tree.manifest.entries.is_empty() {
        return Err(Error::invalid(format!(
            "{} holds nothing to snapshot",
            root.display()
        )));
    }

    if let Some(path) = index_path
        && !seen.is_empty()
    {
        save_index(path, seen)?;
    }
    Ok(tree)
}

// A digest of every entry's path, stamp, and mode: it changes when the
// tree does, without reading a file.
pub(crate) fn fingerprint(root: &Path, selection: &Selection) -> Result<ContentDigest> {
    let mut text = String::new();
    for item in list(root, selection)? {
        let line = match &item.kind {
            Kind::Directory => format!("d {}\n", item.relative),
            Kind::Link(target) => format!("l {} {target}\n", item.relative),
            Kind::File(metadata) => format!(
                "f {} {:?} {:o}\n",
                item.relative,
                Stamp::of(metadata),
                metadata.permissions().mode()
            ),
        };
        text.push_str(&line);
    }
    Ok(ContentDigest::of(text.as_bytes()))
}

// The files that a snapshot takes, by their paths in the tree.
pub(crate) fn files(root: &Path, selection: &Selection) -> Result<Vec<String>> {
    let mut files: Vec<String> = list(root, selection)?
        .into_iter()
        .filter(|item| matches!(item.kind, Kind::File(_)))
        .map(|item| item.relative)
        .collect();
    files.sort();
    Ok(files)
}

// The entries below `root`, without those that go away during the walk.
fn list(root: &Path, selection: &Selection) -> Result<Vec<Listed>> {
    let mut overrides = OverrideBuilder::new(root);
    for pattern in &selection.exclude {
        overrides.add(&format!("!{pattern}")).map_err(|error| {
            Error::invalid(format!("sync.exclude {pattern:?}")).with_source(error)
        })?;
    }

    let overrides = overrides
        .build()
        .map_err(|error| Error::invalid("sync.exclude").with_source(error))?;
    let base = root.to_owned();
    let selected = selection.clone();
    let by_git = matches!(selection.rules, Rules::Git);
    let walker = WalkBuilder::new(root)
        .standard_filters(by_git)
        .hidden(false)
        .parents(false)
        .git_global(false)
        .require_git(false)
        .follow_links(false)
        .overrides(overrides)
        .filter_entry(move |entry| {
            entry
                .path()
                .strip_prefix(&base)
                .is_ok_and(|relative| selected.takes(relative))
        })
        .sort_by_file_name(Ord::cmp)
        .build();
    let mut listed = Vec::new();
    for entry in walker {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) if is_gone(&error) => continue,
            Err(error) => return Err(Error::invalid("walking the tree").with_source(error)),
        };
        if entry.depth() == 0 {
            continue;
        }

        let path = entry.path().to_owned();
        // no-slop-allow: no-discarded-error -- the walk starts at `root`, so this never fails
        let relative = path
            .strip_prefix(root)
            .map_err(|_| Error::internal("the walk left the tree"))?;
        let relative = relative
            .to_str()
            .ok_or_else(|| {
                Error::invalid(format!("the file name {} is not UTF-8", relative.display()))
            })?
            .to_owned();
        let Some(metadata) = fs::symlink_metadata(&path).ignore_not_found()? else {
            continue;
        };
        let kind = if metadata.is_dir() {
            Kind::Directory
        } else if metadata.is_symlink() {
            let Some(target) = fs::read_link(&path).ignore_not_found()? else {
                continue;
            };
            Kind::Link(
                target
                    .to_str()
                    .ok_or_else(|| {
                        Error::invalid(format!("{relative} links to a path not in UTF-8"))
                    })?
                    .to_owned(),
            )
        } else if metadata.is_file() {
            Kind::File(metadata)
        } else {
            // Sockets, pipes, and devices have no contents to send.
            continue;
        };
        listed.push(Listed {
            relative,
            path,
            kind,
        });
    }

    if let Rules::Docker(ignore) = &selection.rules {
        drop_ignored(&mut listed, ignore);
    }

    for path in &selection.only {
        if !listed
            .iter()
            .any(|item| Path::new(&item.relative).starts_with(path))
        {
            return Err(Error::invalid(format!(
                "--only {path}: {} has nothing there, or it's under --out or named by an ignore file; a line with ! in a .ignore file brings it back",
                root.display()
            )));
        }
    }
    Ok(listed)
}

// Drops the directories that a rule leaves out, but for those that hold what
// another one brought back.
fn drop_ignored(listed: &mut Vec<Listed>, ignore: &DockerIgnore) {
    let mut kept = BTreeSet::new();
    // A directory comes before what is in it.
    for item in listed.iter().rev() {
        if !ignore.excludes(&item.relative) || kept.contains(&item.relative) {
            kept.insert(item.relative.clone());
            if let Some((parent, _)) = item.relative.rsplit_once('/') {
                kept.insert(parent.to_owned());
            }
        }
    }

    listed.retain(|item| kept.contains(&item.relative));
}

// A tree over the dataset's limits fails with the directories that hold the
// most entries, so the user knows what to exclude.
fn check_limits(listed: &[Listed], advice: &str) -> Result<()> {
    if listed.len() <= MAX_ENTRIES {
        return Ok(());
    }

    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for item in listed {
        // Counted in the directory two levels down at most.
        let parent = item
            .relative
            .rsplit_once('/')
            .map_or(".", |(parent, _)| parent);
        let directory = match parent.match_indices('/').nth(1) {
            Some((end, _)) => &parent[..end],
            None => parent,
        };
        *counts.entry(directory).or_default() += 1;
    }

    let mut largest: Vec<(&str, usize)> = counts.into_iter().collect();
    largest.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(right.0)));
    let named: Vec<String> = largest
        .iter()
        .take(LARGEST)
        .map(|(directory, count)| format!("{directory}/ ({count})"))
        .collect();
    Err(Error::quota_exceeded(format!(
        "the tree has {} files and directories, and a snapshot holds at most {MAX_ENTRIES}; the largest directories are {}; {advice}",
        listed.len(),
        named.join(", ")
    )))
}

// None for a file that is gone.
fn digest(path: &Path, stamp: &Stamp, known: Option<Seen>) -> Result<Option<ContentDigest>> {
    if let Some(seen) = known.filter(|seen| seen.stamp == *stamp) {
        return Ok(Some(seen.digest));
    }

    let Some(file) = File::open(path).ignore_not_found()? else {
        return Ok(None);
    };
    Ok(Some(ContentDigest::read(file)?))
}

fn is_gone(error: &ignore::Error) -> bool {
    error
        .io_error()
        .is_some_and(|error| error.kind() == io::ErrorKind::NotFound)
}

fn nanoseconds(seconds: i64, rest: i64) -> i128 {
    i128::from(seconds) * i128::from(SECOND_NANOS) + i128::from(rest)
}

// `~/.cache/capsid/trees/<digest of the root's path>.json`, or none when the
// user has no home.
fn index_path(root: &Path) -> Option<PathBuf> {
    let key = ContentDigest::of(root.as_os_str().as_encoded_bytes());
    Some(
        cache_directory()?
            .join("trees")
            .join(format!("{}.json", key.hex())),
    )
}

fn save_index(path: &Path, files: HashMap<String, Seen>) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let index = Index {
        version: INDEX_VERSION,
        files,
    };
    let bytes = serde_json::to_vec(&index)?;
    files::atomic_write(path, |file| file.write_all(&bytes))?;
    Ok(())
}

// Where a link leads inside the tree, or `None` outside it.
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

// `path` is relative and stays inside the tree: no `.`, `..`, or root.
pub(crate) fn check_path(path: &str, what: &str) -> Result<()> {
    let parsed = Path::new(path);
    if path.is_empty()
        || parsed.is_absolute()
        || parsed
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(Error::invalid(format!(
            "{what} is a path of the tree relative to its root, such as renders/"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
