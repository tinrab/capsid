use std::{
    collections::BTreeSet,
    fs::{self, File},
    io, mem,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{
    files,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::{FileLock, try_lock_file};
use capsid_model::{
    Instance, InstanceId, RequestId,
    api::route,
    dataset::{Entry, Manifest},
    files::FsOperation,
};
use capsid_protocol::{
    ContentDigest, HashingWriter, MAX_ARGS,
    copy::{MAX_BYTES, MAX_ENTRIES},
};
use tokio::time;

use crate::{
    dataset,
    dev::{Found, quote},
    home::cache_directory,
    instance::{exec, files::Files, shell},
    output::Output,
    tree,
};

// The file of the box's tree that says which snapshots the box may hold, one
// on each line.
pub(crate) const VERSION_FILE: &str = ".capsid-version";

// The git directory that records what the laptop pushed, beside the tree, so
// `dev diff` shows only the box's own changes.
pub(crate) const GIT_DIRECTORY: &str = ".capsid-git";

// The most of the version file that a push reads.
const MARKS_BYTES: u64 = 64 * KIB;

// What a script's command takes before its paths: the shell, its options, the
// script, and the script's name.
const SCRIPT_ARGUMENTS: usize = 4;

// How many bytes of paths one command takes, so that it fits in a message to
// the guest.
const PATHS_BYTES: usize = bytes_usize(32 * KIB);

// How often a push looks whether another one to the same box has ended.
const LOCK_INTERVAL: Duration = Duration::from_millis(200);

// Removes files and links, and leaves a directory that the box has in the
// place of one.
const REMOVE_FILES: &str = r#"for path; do
if [ -L "$path" ] || { [ -e "$path" ] && [ ! -d "$path" ]; }; then rm -f -- "$path"; fi
done"#;

// Removes directories, except those in which the box has files of its own.
const REMOVE_DIRECTORIES: &str = r#"for path; do
if [ -d "$path" ] && [ ! -L "$path" ] && [ -z "$(ls -A -- "$path")" ]; then rmdir -- "$path"; fi
done"#;

// Removes directories that a file or a link takes the place of, with all they
// hold.
const REMOVE_REPLACED: &str = r#"for path; do
if [ -d "$path" ] && [ ! -L "$path" ]; then rm -rf -- "$path"; fi
done"#;

// A version of the sources dataset of the project at `project`, which is
// another project's for a box seeded from a prebuild or a fork.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Mark {
    project: String,

    number: u32,

    // Whether the push of it ended; of one that didn't, the box holds a part.
    finished: bool,
}

impl Mark {
    // `PROJECT:NUMBER`, after a `+` while the push hasn't ended.
    fn parse(line: &str) -> Option<Self> {
        let (line, finished) = match line.strip_prefix('+') {
            Some(line) => (line, false),
            None => (line, true),
        };
        let (project, number) = line.rsplit_once(':')?;
        Some(Self {
            project: project.to_owned(),
            number: number.parse().ok()?,
            finished,
        })
    }

    fn line(&self) -> String {
        let started = if self.finished { "" } else { "+" };
        format!("{started}{}", version_mark(&self.project, self.number))
    }
}

// What a push changes in the box.
struct Difference {
    // Files and links to remove.
    files: Vec<String>,

    // Directories to remove, each after those below it.
    directories: Vec<String>,

    // Directories that a file or a link takes the place of.
    replaced: Vec<String>,

    // The entries of the new snapshot to write.
    written: Vec<String>,
}

// The laptop wins: an entry that the box may hold differently is written again,
// and an entry the snapshot lost is removed. `held` has every snapshot that
// the box may hold a part of. Paths that none of them has, such as excluded
// build directories, are not touched.
fn difference(held: &[Manifest], new: &Manifest) -> Difference {
    let mut files = BTreeSet::new();
    let mut directories = BTreeSet::new();
    let mut replaced = BTreeSet::new();
    for (path, entry) in held.iter().flat_map(|manifest| &manifest.entries) {
        match (entry, new.entries.get(path)) {
            (Entry::Directory, None) => directories.insert(path),
            (Entry::Directory, Some(Entry::File { .. } | Entry::Link { .. })) => {
                replaced.insert(path)
            }
            (Entry::File { .. } | Entry::Link { .. }, None | Some(Entry::Directory)) => {
                files.insert(path)
            }
            _ => false,
        };
    }

    let written = new
        .entries
        .iter()
        .filter(|(path, entry)| {
            held.is_empty()
                || held
                    .iter()
                    .any(|manifest| manifest.entries.get(*path) != Some(*entry))
        })
        .map(|(path, _)| path.clone())
        .collect();
    Difference {
        files: files.into_iter().cloned().collect(),
        directories: directories.into_iter().rev().cloned().collect(),
        replaced: replaced.into_iter().cloned().collect(),
        written,
    }
}

// Snapshots the tree and brings the box to it, then returns the version.
pub(crate) async fn push(
    client: &Client,
    project: &str,
    found: &Found,
    box_: &Instance,
    output: Output,
) -> Result<u32> {
    // Held until the box has the snapshot, so the later of two pushes also has
    // the newer tree.
    let _lock = lock(box_.id, output).await?;
    let version = tree::take(client, &found.tree()?, output).await?;
    let root = &found.file.environment.working_directory;
    let files = Files::of(client, box_)?;
    let mut marks = read_marks(&files, root).await?;
    let mut mark = Mark {
        project: project.to_owned(),
        number: version.number,
        finished: true,
    };
    if marks == [mark.clone()] {
        return Ok(version.number);
    }

    let sources = found.sources()?;
    let mut held = Vec::with_capacity(marks.len());
    for mark in &marks {
        let source = client.clone().in_project(Some(mark.project.clone()));
        held.push(dataset::manifest(&source, &sources, mark.number).await?);
    }

    let new = dataset::manifest(client, &sources, version.number).await?;
    let difference = difference(&held, &new);
    let batches = batches(&new, &difference.written)?;
    if !marks
        .iter()
        .any(|held| held.project == mark.project && held.number == mark.number)
    {
        mark.finished = false;
        marks.push(mark.clone());
        write_marks(&files, root, &marks).await?;
    }

    for (script, paths) in [
        (REMOVE_FILES, &difference.files),
        (REMOVE_DIRECTORIES, &difference.directories),
        (REMOVE_REPLACED, &difference.replaced),
    ] {
        if !on_paths(client, box_, root, script, paths).await? {
            return Err(Error::internal("removing paths in the box failed"));
        }
    }

    for batch in batches {
        upload(client, box_, found, &new, &batch, root).await?;
    }

    record(client, box_, root, &difference, &new, &mark).await?;
    mark.finished = true;
    write_marks(&files, root, &[mark]).await?;
    output.progress(format_args!(
        "push: {} written, {} removed, version {}",
        difference.written.len(),
        difference.files.len() + difference.directories.len() + difference.replaced.len(),
        version.number
    ));
    Ok(version.number)
}

// Keeps other pushes from this machine away from the box; none when the user
// has no home to keep the lock in.
async fn lock(instance: InstanceId, output: Output) -> Result<Option<FileLock>> {
    let Some(directory) = cache_directory() else {
        return Ok(None);
    };
    let directory = directory.join("pushes");
    files::private_directory(&directory)?;
    let path = directory.join(format!("{instance}.lock"));
    let mut waits = false;
    loop {
        if let Some(lock) = try_lock_file(&path)? {
            return Ok(Some(lock));
        }

        if !waits {
            output.progress(format_args!("push: waiting for another push to the box"));
            waits = true;
        }

        time::sleep(LOCK_INTERVAL).await;
    }
}

// What a finished line of `VERSION_FILE` holds for `number` of the project at
// `project`.
pub(crate) fn version_mark(project: &str, number: u32) -> String {
    format!("{project}:{number}")
}

// The snapshots the box may hold, or none for a box that no push reached yet.
async fn read_marks(files: &Files<'_>, root: &str) -> Result<Vec<Mark>> {
    let path = format!("{root}/{VERSION_FILE}");
    let (bytes, whole) = match files.read(&path, 0, MARKS_BYTES).await {
        Ok(read) => read,
        Err(error) if error.is_not_found() => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    parse_marks(&bytes).filter(|_| whole).ok_or_else(|| {
        Error::conflict(format!(
            "{path} in the box names no snapshots; remove it there, and the next push sends the whole tree"
        ))
    })
}

fn parse_marks(bytes: &[u8]) -> Option<Vec<Mark>> {
    String::from_utf8_lossy(bytes)
        .lines()
        .map(Mark::parse)
        .collect()
}

// Puts the file in place whole, so that an interrupted push leaves the old one.
async fn write_marks(files: &Files<'_>, root: &str, marks: &[Mark]) -> Result<()> {
    let path = format!("{root}/{VERSION_FILE}");
    let new = format!("{path}.new");
    let text: String = marks.iter().map(|mark| mark.line() + "\n").collect();
    files.write_at(&new, 0, text.into_bytes(), true).await?;
    files
        .call(FsOperation::Rename {
            from: new,
            to: path,
        })
        .await?;
    Ok(())
}

// Runs `script` in the box's tree with `paths` as its arguments, in as many
// commands as they take. False if one of them failed.
async fn on_paths(
    client: &Client,
    box_: &Instance,
    root: &str,
    script: &str,
    paths: &[String],
) -> Result<bool> {
    for paths in groups(paths) {
        let argv = script_argv(root, script, paths);
        if !exec::streamed(client, box_, argv, None).await?.succeeded() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn script_argv(root: &str, script: &str, paths: &[String]) -> Vec<String> {
    let mut argv = shell::script(format!("cd {}\n{script}", quote(root)));
    argv.push("sh".to_owned());
    argv.extend_from_slice(paths);
    argv
}

// The paths in groups that one command takes.
fn groups(paths: &[String]) -> Vec<&[String]> {
    let mut groups = Vec::new();
    let mut start = 0;
    let mut bytes = 0;
    for (index, path) in paths.iter().enumerate() {
        let full = index - start == MAX_ARGS - SCRIPT_ARGUMENTS || bytes + path.len() > PATHS_BYTES;
        if full && index > start {
            groups.push(&paths[start..index]);
            start = index;
            bytes = 0;
        }

        bytes += path.len();
    }

    if start < paths.len() {
        groups.push(&paths[start..]);
    }
    groups
}

// The written entries in groups that one upload carries. A file larger than
// an upload can't be pushed.
fn batches(new: &Manifest, written: &[String]) -> Result<Vec<Vec<String>>> {
    let mut batches = Vec::new();
    let mut batch: Vec<String> = Vec::new();
    let mut entries = BTreeSet::new();
    let mut bytes = 0;
    for path in written {
        let size = match new.entries.get(path) {
            Some(Entry::File { bytes, .. }) => *bytes,
            _ => 0,
        };
        if size > MAX_BYTES {
            return Err(Error::quota_exceeded(format!(
                "{path} is larger than a push carries ({MAX_BYTES} bytes); exclude it, or read it from a dataset"
            )));
        }

        let mut needed: Vec<String> = parents(path).collect();
        needed.push(path.clone());
        let more = needed
            .iter()
            .filter(|path| !entries.contains(*path))
            .count();
        if !batch.is_empty() && (entries.len() + more > MAX_ENTRIES || bytes + size > MAX_BYTES) {
            batches.push(mem::take(&mut batch));
            entries.clear();
            bytes = 0;
        }

        entries.extend(needed);
        bytes += size;
        batch.push(path.clone());
    }

    if !batch.is_empty() {
        batches.push(batch);
    }
    Ok(batches)
}

fn parents(path: &str) -> impl Iterator<Item = String> + '_ {
    path.match_indices('/')
        .map(|(end, _)| path[..end].to_owned())
}

// Sends one batch: a staging tree of the entries, merged into the box's tree.
async fn upload(
    client: &Client,
    box_: &Instance,
    found: &Found,
    new: &Manifest,
    batch: &[String],
    root: &str,
) -> Result<()> {
    let staging = tempfile::tempdir()?;
    for path in batch {
        let target = staging.path().join(path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }

        match new.entries.get(path) {
            Some(Entry::Directory) => fs::create_dir_all(&target)?,
            Some(Entry::Link { target: link }) => symlink(link, &target)?,
            Some(Entry::File {
                digest, executable, ..
            }) => {
                stage_file(&found.root.join(path), &target, digest)?;
                let mode = if *executable { 0o755 } else { 0o644 };
                fs::set_permissions(&target, fs::Permissions::from_mode(mode))?;
            }
            None => {}
        }
    }

    let source = staging.path().join(".");
    client
        .copy_into(
            &route::instance_files(box_.id),
            RequestId::new(),
            Some(box_.attempt),
            &source,
            root.as_bytes().to_vec(),
        )
        .await?;
    Ok(())
}

// Copies a file of the tree, which has to be what the snapshot read.
fn stage_file(source: &Path, target: &Path, digest: &ContentDigest) -> Result<()> {
    let mut copy = HashingWriter::new(File::create(target)?);
    io::copy(&mut File::open(source)?, &mut copy)?;
    if copy.digest() != *digest {
        return Err(Error::conflict(format!(
            "{} changed while it was pushed; push again",
            source.display()
        )));
    }
    Ok(())
}

// The git command of the box's pushed tree, with `root` quoted for the shell.
pub(crate) fn git(root: &str) -> String {
    format!(
        "git --git-dir={} --work-tree={} -c user.name=capsid -c user.email=capsid@localhost",
        quote(&format!("{root}/{GIT_DIRECTORY}")),
        quote(root)
    )
}

// Takes removed paths out of the index of the box's git directory. Git knows
// no directories, and may not know a file that an interrupted push left.
fn forget_paths(root: &str) -> String {
    format!(
        "{} --literal-pathspecs rm -r -q --cached --ignore-unmatch -- \"$@\"",
        git(root)
    )
}

// Adds written files and links, those that an ignore file names included.
fn add_paths(root: &str) -> String {
    format!("{} --literal-pathspecs add -A -f -- \"$@\"", git(root))
}

// Commits what was pushed to the box's git directory, so the box's own changes
// stay apart. An image without git has no such directory.
async fn record(
    client: &Client,
    box_: &Instance,
    root: &str,
    difference: &Difference,
    new: &Manifest,
    mark: &Mark,
) -> Result<()> {
    // A directory would bring in the files that only the box has in it.
    let written: Vec<String> = difference
        .written
        .iter()
        .filter(|path| !matches!(new.entries.get(*path), Some(Entry::Directory)))
        .cloned()
        .collect();
    let message = quote(&format!(
        "push {}",
        version_mark(&mark.project, mark.number)
    ));
    let commit = format!("{} commit -q --allow-empty -m {message}", git(root));
    let with_git = |command: &str| {
        format!("command -v git >/dev/null && [ -d {GIT_DIRECTORY} ] || exit 0\n{command}")
    };
    let recorded = on_paths(
        client,
        box_,
        root,
        &with_git(&forget_paths(root)),
        &difference.files,
    )
    .await?
        && on_paths(client, box_, root, &with_git(&add_paths(root)), &written).await?
        && exec::streamed(
            client,
            box_,
            script_argv(root, &with_git(&commit), &[]),
            None,
        )
        .await?
        .succeeded();
    if !recorded {
        return Err(Error::internal(
            "recording the push in the box's git failed",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
