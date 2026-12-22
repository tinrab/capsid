use std::{
    collections::BTreeSet,
    env,
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::{PermissionsExt as _, symlink},
    path::{Component, Path, PathBuf},
};

use capsid_core::units::GIB;
use capsid_error::{Error, Result};
use capsid_model::release::{CAPSID, FormatChange, OtherRelease, RELEASE_FILE, Release};
use capsid_protocol::ContentDigest;
use rustix::fs::syncfs;
use ruzstd::decoding::StreamingDecoder;
use tar::EntryType;
use tempfile::{Builder, TempDir};

use crate::install::layout::{COMMAND_LINK, CURRENT, CURRENT_CAPSID, RELEASES};

// Starting values: a release is about half a GiB, and a few hundred files.
const MAX_RELEASE_BYTES: u64 = 4 * GIB;

const MAX_ENTRIES: usize = 10_000;

const EXECUTABLE: u32 = 0o755;

const PLAIN: u32 = 0o644;

// The release this binary came with: the directory above its `bin`.
pub(crate) fn own() -> Result<PathBuf> {
    let program = env::current_exe()?.canonicalize()?;
    let root = program
        .parent()
        .and_then(Path::parent)
        .filter(|root| root.join(RELEASE_FILE).is_file())
        .ok_or_else(|| {
            Error::invalid(format!(
                "{} has no {RELEASE_FILE} beside it; run capsid install from an unpacked release",
                program.display()
            ))
        })?;
    Ok(root.to_owned())
}

// The release a directory holds, checked against its `release.json`: every
// file it names, with its digest, size, and mode, and nothing else.
pub(crate) fn open(root: &Path) -> Result<Release> {
    let release: Release = serde_json::from_slice(&fs::read(root.join(RELEASE_FILE))?)?;
    release.validate()?;
    let mut found = BTreeSet::new();
    walk(root, root, &mut found)?;
    found.remove(RELEASE_FILE);
    if let Some(extra) = found.iter().find(|path| !release.files.contains_key(*path)) {
        return Err(Error::invalid(format!(
            "{extra} is in the release but not in its {RELEASE_FILE}"
        )));
    }

    for (path, file) in &release.files {
        let full = root.join(path);
        let mismatch = || Error::invalid(format!("{path} is not the file the release names"));
        let metadata = fs::symlink_metadata(&full).map_err(|error| {
            Error::invalid(format!("the release has no {path}")).with_source(error)
        })?;
        if !metadata.is_file()
            || metadata.len() != file.size_bytes
            || (metadata.permissions().mode() & 0o111 != 0) != file.executable
        {
            return Err(mismatch());
        }

        if ContentDigest::read(File::open(&full)?)? != file.digest {
            return Err(mismatch());
        }
    }
    Ok(release)
}

// Every regular file under `directory`, by its path from `root`; a release
// holds no links or devices.
fn walk(root: &Path, directory: &Path, found: &mut BTreeSet<String>) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = entry.path();
        if kind.is_dir() {
            walk(root, &path, found)?;
        } else if kind.is_file() {
            let relative = path
                .strip_prefix(root)
                .map_err(|error| Error::internal("a walk left its root").with_source(error))?;
            found.insert(relative.to_string_lossy().into_owned());
        } else {
            return Err(Error::invalid(format!(
                "{} is neither a file nor a directory",
                path.display()
            )));
        }
    }
    Ok(())
}

// Copies the release at `source` under `releases`, unless it is there
// already, and returns where it is.
pub(crate) fn place(source: &Path, release: &Release, releases: &Path) -> Result<PathBuf> {
    let target = releases.join(&release.version);
    if source == target {
        return Ok(target);
    }

    if installed(&target, release)? {
        return Ok(target);
    }

    let staging = staging(releases)?;
    for (path, file) in &release.files {
        let destination = staging.path().join(path);
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent)?;
        }

        fs::copy(source.join(path), &destination)?;
        set_mode(&destination, file.executable)?;
    }

    fs::copy(source.join(RELEASE_FILE), staging.path().join(RELEASE_FILE))?;
    set_mode(&staging.path().join(RELEASE_FILE), false)?;
    settle(staging, &target, releases)?;
    Ok(target)
}

// Unpacks the compressed archive that `cluster up` sends on standard input
// under `releases`, and checks it before it keeps it.
pub(crate) fn receive(source: impl Read, releases: &Path) -> Result<Release> {
    let staging = staging(releases)?;
    let decoder = StreamingDecoder::new(source)
        .map_err(|error| Error::invalid("the release is not zstd").with_source(error))?;
    let mut archive = tar::Archive::new(decoder);
    let mut total: u64 = 0;
    for (index, entry) in archive.entries()?.enumerate() {
        if index >= MAX_ENTRIES {
            return Err(Error::invalid(format!(
                "a release has at most {MAX_ENTRIES} entries"
            )));
        }

        let mut entry = entry?;
        let name = entry.path()?.into_owned();
        let Some(relative) = inside(&name)? else {
            continue;
        };
        let destination = staging.path().join(&relative);
        match entry.header().entry_type() {
            EntryType::Directory => fs::create_dir_all(&destination)?,
            EntryType::Regular => {
                total = total.saturating_add(entry.header().size()?);
                if total > MAX_RELEASE_BYTES {
                    return Err(Error::invalid(format!(
                        "a release has at most {MAX_RELEASE_BYTES} bytes"
                    )));
                }

                if let Some(parent) = destination.parent() {
                    fs::create_dir_all(parent)?;
                }

                io::copy(&mut entry, &mut File::create_new(&destination)?)?;
                let executable = entry.header().mode()? & 0o111 != 0;
                set_mode(&destination, executable)?;
            }
            _ => {
                return Err(Error::invalid(format!(
                    "{} in the release is neither a file nor a directory",
                    name.display()
                )));
            }
        }
    }

    let release = open(staging.path())?;
    let target = releases.join(&release.version);
    if !installed(&target, &release)? {
        settle(staging, &target, releases)?;
    }
    Ok(release)
}

// The release in an archive and its `capsid`, which a host runs to receive
// the rest.
pub(crate) fn program(archive: impl Read) -> Result<(Release, Vec<u8>)> {
    let decoder = StreamingDecoder::new(archive)
        .map_err(|error| Error::invalid("the release is not zstd").with_source(error))?;
    let mut archive = tar::Archive::new(decoder);
    let mut release: Option<Release> = None;
    let mut program = Vec::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        let name = entry.path()?.into_owned();
        match inside(&name)? {
            Some(path) if path == Path::new(CAPSID) => {
                entry.read_to_end(&mut program)?;
            }
            Some(path) if path == Path::new(RELEASE_FILE) => {
                release = Some(serde_json::from_reader(&mut entry)?);
            }
            _ => {}
        }
    }

    let release =
        release.ok_or_else(|| Error::invalid(format!("the archive has no {RELEASE_FILE}")))?;
    release.validate()?;
    if release.files.get(CAPSID).map(|file| &file.digest) != Some(&ContentDigest::of(&program)) {
        return Err(Error::invalid(format!(
            "{CAPSID} is not the file the release names"
        )));
    }
    Ok((release, program))
}

// A path of the archive without its top directory, `capsid-VERSION`, or
// `None` for the top directory itself.
pub(crate) fn inside(name: &Path) -> Result<Option<PathBuf>> {
    let mut components = name.components();
    let top = components.next();
    let rest = components.as_path();
    let plain = matches!(top, Some(Component::Normal(_)))
        && rest
            .components()
            .all(|component| matches!(component, Component::Normal(_)));
    if !plain {
        return Err(Error::invalid(format!(
            "{} is not a path inside the release",
            name.display()
        )));
    }
    Ok((!rest.as_os_str().is_empty()).then(|| rest.to_owned()))
}

fn installed(target: &Path, release: &Release) -> Result<bool> {
    if !target.exists() {
        return Ok(false);
    }

    if open(target)? == *release {
        return Ok(true);
    }
    Err(Error::conflict(format!(
        "{} holds another release of version {}",
        target.display(),
        release.version
    )))
}

// A directory beside the releases that is gone again unless `settle` keeps it.
fn staging(releases: &Path) -> Result<TempDir> {
    fs::create_dir_all(releases)?;
    Ok(Builder::new()
        .prefix(".staging-")
        .permissions(fs::Permissions::from_mode(EXECUTABLE))
        .tempdir_in(releases)?)
}

// Moves a checked release into place, with its files on disk first, so a
// power cut can't leave a broken release under its version.
fn settle(staging: TempDir, target: &Path, releases: &Path) -> Result<()> {
    syncfs(File::open(staging.path())?)?;
    fs::rename(staging.path(), target)?;
    let _ = staging.keep();
    File::open(releases)?.sync_all()?;
    Ok(())
}

fn set_mode(path: &Path, executable: bool) -> Result<()> {
    let mode = if executable { EXECUTABLE } else { PLAIN };
    fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    Ok(())
}

// Points `/opt/capsid/current` at a release, and `/usr/local/bin/capsid` at
// its program, each by renaming a new link over the old one.
pub(crate) fn make_current(version: &str) -> Result<()> {
    replace_link(&Path::new(RELEASES).join(version), Path::new(CURRENT))?;
    replace_link(Path::new(CURRENT_CAPSID), Path::new(COMMAND_LINK))
}

fn replace_link(target: &Path, link: &Path) -> Result<()> {
    if let Some(parent) = link.parent() {
        fs::create_dir_all(parent)?;
    }

    let partial = link.with_extension("partial");
    match fs::remove_file(&partial) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }

    symlink(target, &partial)?;
    fs::rename(&partial, link)?;
    Ok(())
}

// Refuses to replace the current release with one of other formats, since
// nothing migrates what it wrote.
pub(crate) fn check_upgrade(next: &Release) -> Result<()> {
    let installed: OtherRelease =
        serde_json::from_slice(&fs::read(Path::new(CURRENT).join(RELEASE_FILE))?)?;
    let changes = installed.formats.changes(&next.formats);
    if changes.is_empty() {
        return Ok(());
    }
    Err(Error::precondition_failed(refusal(
        &installed,
        &next.version,
        &changes,
    )))
}

pub(crate) fn refusal(from: &OtherRelease, to: &str, changes: &[FormatChange]) -> String {
    let changes: Vec<String> = changes.iter().map(FormatChange::to_string).collect();
    format!(
        "Capsid {} can't be upgraded to {} in place, since formats changed: {}",
        from.version,
        to,
        changes.join(", ")
    )
}

// Removes the releases that aren't in `kept` and that no process runs from: a
// supervisor that started before an upgrade still runs the old release.
pub(crate) fn sweep<'a>(releases: &Path, kept: impl Iterator<Item = &'a String>) -> Result<()> {
    let kept: BTreeSet<&str> = kept.map(String::as_str).collect();
    let running = programs()?;
    for entry in fs::read_dir(releases)? {
        let entry = entry?;
        let name = entry.file_name();
        let path = entry.path();
        let keep = name
            .to_str()
            .is_none_or(|name| name.starts_with('.') || kept.contains(name));
        if !keep && !running.iter().any(|program| program.starts_with(&path)) {
            fs::remove_dir_all(&path)?;
        }
    }
    Ok(())
}

// The executables of the host's processes; one that ends meanwhile, or a
// thread of the kernel, has none.
fn programs() -> Result<BTreeSet<PathBuf>> {
    Ok(fs::read_dir("/proc")?
        .filter_map(|entry| fs::read_link(entry.ok()?.path().join("exe")).ok())
        .collect())
}

// The version `/opt/capsid/current` points at.
pub(crate) fn current() -> Result<Option<String>> {
    match fs::read_link(CURRENT) {
        Ok(target) => Ok(target
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}
