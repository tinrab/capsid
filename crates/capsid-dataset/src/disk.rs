use std::{
    fs::{self, File, FileTimes},
    io::{self, BufWriter, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::SystemTime,
};

use capsid_core::{IgnoreNotFound, Scratch, files, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    ProjectId,
    dataset::{Entry, Manifest},
};
use tar::{EntryType, Header};

use crate::{
    Key,
    files::{object, read_manifest},
};

const BLOCK_BYTES: u64 = 4096;

// Room for the superblock, group descriptors, inode tables, and directories
// beyond the blocks of the files themselves.
const OVERHEAD_BYTES: u64 = 32 * MIB;

// The disk has a tenth more room than its files' blocks take.
const SLACK_DIVISOR: u64 = 10;

// Inodes beyond one for each entry, for what mkfs makes itself.
const SPARE_INODES: usize = 64;

const DISK_MODE: u32 = 0o444;

const DIRECTORY_MODE: u32 = 0o755;

const LINK_MODE: u32 = 0o777;

const FILE_MODE: u32 = 0o644;

const EXECUTABLE_MODE: u32 = 0o755;

// 2000-01-01: a version keeps no times, and a zip archive, such as a Python
// wheel, takes no file from before 1980.
const FILE_TIME: u64 = 946_684_800;

// A version as a read-only ext4 disk for VMs, made once per host and shared by
// every VM there that mounts it. mkfs fills it from a tar whose entries root
// owns, so the files belong to root in the guest though no root wrote them; the
// host never mounts it.
pub fn disk(root: &StateRoot, key: &Key) -> Result<PathBuf> {
    let path = root.dataset_disk(key.project, &key.manifest);
    if path.is_file() {
        // The cache removes what was used longest ago.
        File::open(&path)?.set_times(FileTimes::new().set_modified(SystemTime::now()))?;
        return Ok(path);
    }

    let manifest = Manifest::decode(&read_manifest(root, key)?)?;
    files::private_directory(&key.directory(root).trees())?;
    let archive = Scratch::new(path.with_extension("tar"));
    write_archive(root, key.project, &manifest, archive.path())?;
    let staging = Scratch::new(path.with_extension("ext4.tmp"));
    File::create(staging.path())?.set_len(disk_bytes(&manifest))?;
    let mut mkfs = Command::new("mkfs.ext4");
    mkfs.args(["-q", "-F", "-b"])
        .arg(BLOCK_BYTES.to_string())
        .args(["-m", "0", "-O", "^has_journal"])
        .arg("-N")
        .arg((manifest.entries.len() + SPARE_INODES).to_string())
        .args(["-E", "root_owner=0:0,lazy_itable_init=0,nodiscard"])
        .arg("-d")
        .arg(archive.path())
        .arg(staging.path());
    run(mkfs)?;
    // It isn't in the version, and a build would copy it into an image.
    let mut debugfs = Command::new("debugfs");
    debugfs
        .args(["-w", "-R", "rmdir lost+found"])
        .arg(staging.path());
    run(debugfs)?;
    File::open(staging.path())?.sync_all()?;
    // A jailed VMM reads it as `nobody`.
    fs::set_permissions(staging.path(), fs::Permissions::from_mode(DISK_MODE))?;
    staging.persist(&path)?;
    capsid_host::sync_directory(key.directory(root).trees())?;
    Ok(path)
}

fn run(mut tool: Command) -> Result<()> {
    let output = tool.stdin(Stdio::null()).output()?;
    if output.status.success() {
        return Ok(());
    }
    Err(Error::internal(format!(
        "{} could not make the disk of a dataset version: {}",
        tool.get_program().display(),
        output.status
    )))
}

pub(crate) fn remove_disk(root: &StateRoot, key: &Key) -> Result<()> {
    fs::remove_file(root.dataset_disk(key.project, &key.manifest)).ignore_not_found()?;
    Ok(())
}

fn disk_bytes(manifest: &Manifest) -> u64 {
    let blocks: u64 = manifest
        .entries
        .values()
        .map(|entry| match entry {
            Entry::File { bytes, .. } => bytes.div_ceil(BLOCK_BYTES) + 1,
            Entry::Directory | Entry::Link { .. } => 1,
        })
        .sum();
    let data = blocks * BLOCK_BYTES;
    data + data / SLACK_DIVISOR + OVERHEAD_BYTES
}

// The version's entries in name order, so a directory comes before what it
// holds, owned by root.
fn write_archive(
    root: &StateRoot,
    project: ProjectId,
    manifest: &Manifest,
    path: &Path,
) -> Result<()> {
    let mut builder = tar::Builder::new(BufWriter::new(File::create(path)?));
    for (name, entry) in &manifest.entries {
        let mut header = Header::new_gnu();
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(FILE_TIME);
        match entry {
            Entry::Directory => {
                header.set_entry_type(EntryType::Directory);
                header.set_mode(DIRECTORY_MODE);
                header.set_size(0);
                builder.append_data(&mut header, name, io::empty())?;
            }
            Entry::Link { target } => {
                header.set_entry_type(EntryType::Symlink);
                header.set_mode(LINK_MODE);
                header.set_size(0);
                builder.append_link(&mut header, name, target)?;
            }
            Entry::File {
                digest,
                bytes,
                executable,
            } => {
                header.set_entry_type(EntryType::Regular);
                header.set_mode(if *executable {
                    EXECUTABLE_MODE
                } else {
                    FILE_MODE
                });
                header.set_size(*bytes);
                let content = File::open(object(root, project, digest))?;
                builder.append_data(&mut header, name, content)?;
            }
        }
    }

    builder.into_inner()?.flush()?;
    Ok(())
}
