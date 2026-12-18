use std::{
    collections::{BTreeMap, HashMap},
    env,
    fs::{self, File},
    io::Write as _,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use capsid_client::Client;
use capsid_core::{Category, files, units::SECOND_NANOS};
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, Selector,
    api::route,
    dataset::{CreateRequest, Dataset, Entry, MAX_ENTRIES, Manifest, Version},
};
use capsid_protocol::ContentDigest;
use ignore::{WalkBuilder, overrides::OverrideBuilder};
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::{
    dataset::{publish, send_file},
    dev::Found,
    output::Output,
};

// What a snapshot leaves out besides the ignore files: the repository itself.
const GIT: &str = ".git";

// How many directories a tree over the limits names.
const LARGEST: usize = 8;

const INDEX_VERSION: u32 = 1;

// The files and directories of a working tree, and where each content is.
struct Tree {
    manifest: Manifest,

    sources: BTreeMap<ContentDigest, PathBuf>,
}

// A file as the index last saw it: when its size, time, and inode are the
// same, its digest is too.
#[derive(Serialize, Deserialize)]
struct Seen {
    bytes: u64,

    modified_ns: i128,

    inode: u64,

    digest: ContentDigest,
}

#[derive(Default, Serialize, Deserialize)]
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

// Publishes the working tree as the next version of the environment's sources
// dataset, sending only the files the project lacks.
pub(crate) async fn take(client: &Client, found: &Found, output: Output) -> Result<Version> {
    let root = found.root.clone();
    let exclude = found.file.sync.exclude.clone();
    let tree =
        task::spawn_blocking(move || walk(&root, &exclude, index_path(&root).as_deref())).await??;
    let selector = found.sources()?;
    ensure_dataset(client, &selector).await?;
    output.progress(format_args!(
        "snapshot: {} entries of {}",
        tree.manifest.entries.len(),
        found.root.display()
    ));
    let version = publish(
        client,
        &selector,
        tree.manifest,
        RequestId::new(),
        async |missing| {
            let path = tree
                .sources
                .get(&missing.digest)
                .ok_or_else(|| Error::internal("the controller asks for an unknown file"))?;
            send_file(client, &selector, path, missing).await
        },
    )
    .await?;
    output.progress(format_args!("snapshot: {selector}:{}", version.number));
    Ok(version)
}

// Creates the dataset `name` in the client's project unless it is there.
pub(crate) async fn ensure_dataset(client: &Client, name: &Selector) -> Result<()> {
    let datasets: Vec<Dataset> = client.get(route::DATASETS).await?;
    if datasets
        .iter()
        .any(|dataset| dataset.name.as_str() == name.as_str())
    {
        return Ok(());
    }

    let request = CreateRequest {
        request_id: RequestId::new(),
        name: name.as_str().parse()?,
    };
    match client.post::<_, Dataset>(route::DATASETS, &request).await {
        Ok(_) => Ok(()),
        Err(error) if error.category() == Category::Conflict => Ok(()),
        Err(error) => Err(error.into()),
    }
}

// The tree below `root`, without `.git`, what the ignore files name, and
// `exclude`. Symlinks stay links; a link that leads out of the tree, or to
// something left out, is left out too, with a warning. A file that has not
// changed since the walk that saved `index_path` keeps the digest it had.
fn walk(root: &Path, exclude: &[String], index_path: Option<&Path>) -> Result<Tree> {
    let listed = list(root, exclude)?;
    check_limits(&listed)?;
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
                let digest = digest(&item.path, &metadata, index.files.remove(&item.relative))?;
                seen.insert(
                    item.relative.clone(),
                    Seen {
                        bytes: metadata.len(),
                        modified_ns: modified_ns(&metadata),
                        inode: metadata.ino(),
                        digest: digest.clone(),
                    },
                );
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

    if let Some(path) = index_path {
        save_index(path, seen)?;
    }
    Ok(tree)
}

// A digest of every entry's path, size, time, and inode: it changes when the
// tree does, without reading a file.
pub(crate) fn fingerprint(root: &Path, exclude: &[String]) -> Result<ContentDigest> {
    let mut text = String::new();
    for item in list(root, exclude)? {
        let line = match &item.kind {
            Kind::Directory => format!("d {}\n", item.relative),
            Kind::Link(target) => format!("l {} {target}\n", item.relative),
            Kind::File(metadata) => format!(
                "f {} {} {} {} {:o}\n",
                item.relative,
                metadata.len(),
                modified_ns(metadata),
                metadata.ino(),
                metadata.permissions().mode()
            ),
        };
        text.push_str(&line);
    }
    Ok(ContentDigest::of(text.as_bytes()))
}

fn list(root: &Path, exclude: &[String]) -> Result<Vec<Listed>> {
    let mut overrides = OverrideBuilder::new(root);
    for pattern in exclude {
        overrides.add(&format!("!{pattern}")).map_err(|error| {
            Error::invalid(format!("sync.exclude {pattern:?}")).with_source(error)
        })?;
    }

    let overrides = overrides
        .build()
        .map_err(|error| Error::invalid("sync.exclude").with_source(error))?;
    let walker = WalkBuilder::new(root)
        .hidden(false)
        .parents(false)
        .git_global(false)
        .require_git(false)
        .follow_links(false)
        .overrides(overrides)
        .filter_entry(|entry| entry.file_name() != GIT)
        .sort_by_file_name(Ord::cmp)
        .build();
    let mut listed = Vec::new();
    for entry in walker {
        let entry = entry.map_err(|error| Error::invalid("walking the tree").with_source(error))?;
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
        let metadata = fs::symlink_metadata(&path)?;
        let kind = if metadata.is_dir() {
            Kind::Directory
        } else if metadata.is_symlink() {
            let target = fs::read_link(&path)?;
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
    Ok(listed)
}

// A tree over the dataset's limits fails with the directories that hold the
// most entries, so the user knows what to exclude.
fn check_limits(listed: &[Listed]) -> Result<()> {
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
        "the tree has {} files and directories, and a snapshot holds at most {MAX_ENTRIES}; the largest directories are {}; add what runs don't need to .gitignore or [sync] exclude",
        listed.len(),
        named.join(", ")
    )))
}

fn digest(path: &Path, metadata: &fs::Metadata, seen: Option<Seen>) -> Result<ContentDigest> {
    if let Some(seen) = seen
        && seen.bytes == metadata.len()
        && seen.modified_ns == modified_ns(metadata)
        && seen.inode == metadata.ino()
    {
        return Ok(seen.digest);
    }
    Ok(ContentDigest::read(File::open(path)?)?)
}

fn modified_ns(metadata: &fs::Metadata) -> i128 {
    i128::from(metadata.mtime()) * i128::from(SECOND_NANOS) + i128::from(metadata.mtime_nsec())
}

// `~/.cache/capsid/trees/<digest of the root's path>.json`, or none when the
// user has no home.
fn index_path(root: &Path) -> Option<PathBuf> {
    let cache = env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")))?;
    let key = ContentDigest::of(root.as_os_str().as_encoded_bytes());
    Some(
        cache
            .join("capsid/trees")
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

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use capsid_core::testing::Result;

    use super::*;

    fn names(tree: &Tree) -> Vec<&str> {
        tree.manifest.entries.keys().map(String::as_str).collect()
    }

    #[test]
    fn test_the_walk_skips_git_ignored_and_excluded_paths() -> Result {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        fs::create_dir_all(root.join(".git/objects"))?;
        fs::create_dir_all(root.join("src"))?;
        fs::create_dir_all(root.join("target/debug"))?;
        fs::create_dir_all(root.join("renders"))?;
        fs::write(root.join(".git/HEAD"), "ref")?;
        fs::write(root.join(".gitignore"), "target/\n*.log\n")?;
        fs::write(root.join("src/main.rs"), "fn main() {}")?;
        fs::write(root.join("target/debug/app"), "binary")?;
        fs::write(root.join("build.log"), "log")?;
        fs::write(root.join("renders/a.png"), "png")?;
        fs::write(root.join("scene.blend1"), "backup")?;
        fs::write(root.join(".env.example"), "A=1")?;

        let tree = walk(root, &["renders/".to_owned(), "*.blend1".to_owned()], None)?;
        assert_eq!(
            names(&tree),
            [".env.example", ".gitignore", "src", "src/main.rs"]
        );
        Ok(())
    }

    #[test]
    fn test_links_stay_links_and_executables_keep_their_bit() -> Result {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        fs::create_dir_all(root.join("bin"))?;
        fs::write(root.join("bin/run.sh"), "#!/bin/sh")?;
        fs::set_permissions(root.join("bin/run.sh"), fs::Permissions::from_mode(0o755))?;
        fs::write(root.join("README"), "read me")?;
        symlink("bin/run.sh", root.join("run"))?;
        symlink("/etc/passwd", root.join("outside"))?;
        symlink("missing", root.join("dangling"))?;

        let tree = walk(root, &[], None)?;
        assert_eq!(names(&tree), ["README", "bin", "bin/run.sh", "run"]);
        assert!(matches!(
            tree.manifest.entries["bin/run.sh"],
            Entry::File {
                executable: true,
                ..
            }
        ));
        assert!(matches!(
            tree.manifest.entries["README"],
            Entry::File {
                executable: false,
                ..
            }
        ));
        assert_eq!(
            tree.manifest.entries["run"],
            Entry::Link {
                target: "bin/run.sh".to_owned()
            }
        );
        Ok(())
    }

    #[test]
    fn test_a_tree_over_the_limit_names_its_largest_directories() -> Result {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        fs::create_dir_all(root.join("node_modules/left-pad"))?;
        for index in 0..=MAX_ENTRIES {
            fs::write(root.join(format!("node_modules/left-pad/{index}")), "")?;
        }

        let error = walk(root, &[], None).err().ok_or("the walk passed")?;
        assert!(
            error.to_string().contains("node_modules/left-pad/"),
            "{error}"
        );
        Ok(())
    }
}
