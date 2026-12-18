use std::{
    collections::BTreeSet,
    fs, mem,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::ExitCode,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, RequestId,
    api::route,
    dataset::{Entry, Manifest},
};
use capsid_protocol::copy::{MAX_BYTES, MAX_ENTRIES};

use crate::{
    dataset,
    dev::{Found, quote, snapshot},
    instance::{exec, files::Files},
    output::Output,
};

// The file of the box's tree that holds the snapshot version pushed last, as
// `PROJECT:NUMBER`: a version of the sources dataset of the project at that
// path, which is another project's for a box seeded from a prebuild or a fork.
pub(crate) const VERSION_FILE: &str = ".capsid-version";

// The git directory that records what the laptop pushed, beside the tree, so
// `dev diff` shows only the box's own changes.
pub(crate) const GIT_DIRECTORY: &str = ".capsid-git";

// The most of the version file that a push reads, which a project path fits.
const MARK_BYTES: u64 = 1024;

// How many paths one command in the box takes.
const PATHS_PER_COMMAND: usize = 512;

// What a push changes in the box: the paths to remove first, and the entries
// of the new snapshot to write.
#[derive(Default)]
struct Difference {
    removed: Vec<String>,

    written: Vec<String>,
}

// The laptop wins: an entry the box holds differently is written again, and
// an entry the snapshot lost is removed. Paths the snapshot never held, such
// as excluded build directories, are not touched.
fn difference(old: &Manifest, new: &Manifest) -> Difference {
    let mut difference = Difference::default();
    let mut removed: Vec<&String> = Vec::new();
    for (path, entry) in &old.entries {
        let kept = matches!(
            (entry, new.entries.get(path)),
            (Entry::Directory, Some(Entry::Directory))
                | (Entry::File { .. }, Some(Entry::File { .. }))
                | (Entry::Link { .. }, Some(Entry::Link { .. }))
        );
        // Below a removed directory, the directory's removal does it.
        let covered = removed
            .last()
            .is_some_and(|parent| path.starts_with(&format!("{parent}/")));
        if !kept && !covered {
            removed.push(path);
        }
    }

    difference.removed = removed.into_iter().cloned().collect();
    for (path, entry) in &new.entries {
        if old.entries.get(path) != Some(entry) {
            difference.written.push(path.clone());
        }
    }
    difference
}

// Snapshots the tree and brings the box to it, then returns the version.
pub(crate) async fn push(
    client: &Client,
    project: &str,
    found: &Found,
    box_: &Instance,
    output: Output,
) -> Result<u32> {
    let version = snapshot::take(client, found, output).await?;
    let root = &found.file.environment.working_directory;
    let held = held(client, box_, root).await?;
    let sources = found.sources()?;
    let old = match held {
        Some((from, number)) if from == project && number == version.number => {
            return Ok(version.number);
        }
        Some((from, number)) if from == project => {
            dataset::manifest(client, &sources, number).await?
        }
        Some((from, number)) => {
            let source = client.clone().in_project(Some(from));
            dataset::manifest(&source, &sources, number).await?
        }
        None => Manifest::default(),
    };
    let new = dataset::manifest(client, &sources, version.number).await?;
    let difference = difference(&old, &new);
    for paths in difference.removed.chunks(PATHS_PER_COMMAND) {
        let mut argv = vec!["rm".to_owned(), "-rf".to_owned(), "--".to_owned()];
        argv.extend(paths.iter().map(|path| format!("{root}/{path}")));
        if exec::streamed(client, box_, argv).await? != ExitCode::SUCCESS {
            return Err(Error::internal("removing paths in the box failed"));
        }
    }

    for batch in batches(&new, &difference.written)? {
        upload(client, box_, found, &new, &batch, root).await?;
    }

    let mark = version_mark(project, version.number);
    record(client, box_, root, &difference, &mark).await?;
    output.progress(format_args!(
        "push: {} written, {} removed, version {}",
        difference.written.len(),
        difference.removed.len(),
        version.number
    ));
    Ok(version.number)
}

// What `VERSION_FILE` holds for `number` of the project at `project`.
pub(crate) fn version_mark(project: &str, number: u32) -> String {
    format!("{project}:{number}")
}

// The project and version the box holds, or none for a box that holds none
// yet.
async fn held(client: &Client, box_: &Instance, root: &str) -> Result<Option<(String, u32)>> {
    let files = Files::of(client, box_)?;
    let path = format!("{root}/{VERSION_FILE}");
    match files.read(&path, 0, MARK_BYTES).await {
        Ok((bytes, _)) => {
            let text = String::from_utf8_lossy(&bytes);
            Ok(text
                .trim()
                .rsplit_once(':')
                .and_then(|(project, number)| Some((project.to_owned(), number.parse().ok()?))))
        }
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error),
    }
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
            Some(Entry::File { executable, .. }) => {
                stage_file(&found.root.join(path), &target)?;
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

// A hard link where the file system allows one, else a copy.
fn stage_file(source: &Path, target: &Path) -> Result<()> {
    if fs::hard_link(source, target).is_err() {
        fs::copy(source, target)?;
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

// Records the version in the box, and commits what was pushed to the box's
// git directory, so the box's own changes stay apart. An image without git
// records only the version.
async fn record(
    client: &Client,
    box_: &Instance,
    root: &str,
    difference: &Difference,
    mark: &str,
) -> Result<()> {
    let git = git(root);
    let tree = quote(root);
    let git_directory = quote(&format!("{root}/{GIT_DIRECTORY}"));
    let version_file = quote(&format!("{root}/{VERSION_FILE}"));
    let paths: Vec<&String> = difference
        .removed
        .iter()
        .chain(&difference.written)
        .collect();
    for chunk in paths.chunks(PATHS_PER_COMMAND) {
        let script = format!(
            "command -v git >/dev/null && [ -d {git_directory} ] || exit 0\ncd {tree}\n{git} add -A -- \"$@\""
        );
        let mut argv = vec![
            "/bin/sh".to_owned(),
            "-ec".to_owned(),
            script,
            "sh".to_owned(),
        ];
        argv.extend(chunk.iter().map(|path| (*path).clone()));
        if exec::streamed(client, box_, argv).await? != ExitCode::SUCCESS {
            return Err(Error::internal(
                "recording the push in the box's git failed",
            ));
        }
    }

    let script = format!(
        "if command -v git >/dev/null && [ -d {git_directory} ]; then {git} commit -q --allow-empty -m {message}; fi\necho {mark} > {version_file}",
        message = quote(&format!("push {mark}")),
        mark = quote(mark),
    );
    let argv = vec!["/bin/sh".to_owned(), "-ec".to_owned(), script];
    if exec::streamed(client, box_, argv).await? != ExitCode::SUCCESS {
        return Err(Error::internal("recording the push in the box failed"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::{len_u64, testing::Result};
    use capsid_protocol::ContentDigest;

    use super::*;

    fn file(contents: &[u8]) -> Entry {
        Entry::File {
            digest: ContentDigest::of(contents),
            bytes: len_u64(contents.len()),
            executable: false,
        }
    }

    fn manifest(entries: &[(&str, Entry)]) -> Manifest {
        Manifest {
            entries: entries
                .iter()
                .map(|(path, entry)| ((*path).to_owned(), entry.clone()))
                .collect(),
        }
    }

    #[test]
    fn test_a_push_writes_what_changed_and_removes_what_went() {
        let old = manifest(&[
            ("src", Entry::Directory),
            ("src/a.rs", file(b"a")),
            ("src/b.rs", file(b"b")),
            ("old", Entry::Directory),
            ("old/x", file(b"x")),
            ("swap", file(b"file")),
        ]);
        let new = manifest(&[
            ("src", Entry::Directory),
            ("src/a.rs", file(b"a")),
            ("src/b.rs", file(b"b2")),
            ("src/c.rs", file(b"c")),
            ("swap", Entry::Directory),
            ("swap/inner", file(b"i")),
        ]);
        let difference = difference(&old, &new);
        assert_eq!(difference.removed, ["old", "swap"]);
        assert_eq!(
            difference.written,
            ["src/b.rs", "src/c.rs", "swap", "swap/inner"]
        );
    }

    #[test]
    fn test_batches_split_at_the_upload_limits() -> Result {
        let mut entries = vec![("big".to_owned(), Entry::Directory)];
        let mut written = Vec::new();
        for index in 0..MAX_ENTRIES + 10 {
            let path = format!("big/{index}");
            entries.push((path.clone(), file(b"")));
            written.push(path);
        }

        let new = Manifest {
            entries: entries.into_iter().collect(),
        };
        let batches = batches(&new, &written)?;
        assert_eq!(batches.len(), 2);
        assert_eq!(
            batches.iter().map(Vec::len).sum::<usize>(),
            MAX_ENTRIES + 10
        );
        Ok(())
    }
}
