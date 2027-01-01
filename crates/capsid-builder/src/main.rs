mod error;

use std::{
    collections::HashSet,
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
    process::{Command, ExitCode, Stdio},
};

use capsid_core::{
    ErrorReport, files,
    units::{KIB, MIB, bytes_usize},
};
use capsid_protocol::{
    ContentDigest,
    builder::{
        BLOCK_SIZE, FailureReport, INPUT_LAYOUT, INPUT_REQUEST, LAYOUT_REFERENCE, Report, Request,
        VERSION,
    },
    console,
    image::{FailureCategory, ImageFailure},
};
use uuid::Uuid;

use crate::error::{Error, Result};

const STDERR_LIMIT: usize = bytes_usize(4 * KIB);

const INPUT: &str = "/input";

const ROOTFS: &str = "/work/rootfs";

const OUTPUT_DEVICE: &str = "/dev/vdd";

const UMOCI: &str = "/sbin/umoci";

const MKE2FS: &str = "/sbin/mke2fs";

// 2100-01-01. The patched mke2fs copies each file's mtime into its atime and
// ctime under fake time, and clamps times after it, so this clamps nothing an
// image holds today.
const FIXED_TIME: &str = "4102444800";

const INODE_BYTES: &str = "256";

// Inodes beyond the measured file count, for what mke2fs itself creates, such
// as lost+found.
const EXTRA_INODES: u64 = 16;

// Room for the ext4 journal and allocation metadata of a small image.
const JOURNAL_RESERVE: u64 = 16 * MIB;

// One quarter of the data size is left free for directory growth and block
// allocation slack.
const SLACK_DIVISOR: u64 = 4;

const MIN_OUTPUT_BYTES: u64 = 32 * MIB;

fn read_request() -> Result<Request> {
    let request: Request =
        serde_json::from_reader(File::open(Path::new(INPUT).join(INPUT_REQUEST))?)?;
    if request.version != VERSION {
        return Err(Error::invalid(
            "the builder's request has another protocol version",
        ));
    }
    Ok(request)
}

// Unpacks the image and copies its files to the output disk. The host checked
// the image, and the application guest resolves its users at launch.
fn run(request: Request) -> Result<()> {
    let capacity = files::block_device_bytes(&File::open(OUTPUT_DEVICE)?).map_err(|error| {
        Error::invalid("builder output is not its assigned block device").with_source(error)
    })?;
    let image = format!("{INPUT}/{INPUT_LAYOUT}:{LAYOUT_REFERENCE}");
    status(Command::new(UMOCI).args(["raw", "unpack", "--image", &image, ROOTFS]))?;
    let (files, data_bytes) = measure_tree(Path::new(ROOTFS))?;
    let output_bytes = filesystem_size(files, data_bytes, capacity)?;
    // The same image gives the same disk: the UUID and hash seed come from
    // the image, and fake time keeps the clock out of every timestamp.
    let uuid = filesystem_uuid(&request.image)?.to_string();
    status(
        Command::new(MKE2FS)
            .env("E2FSPROGS_FAKE_TIME", FIXED_TIME)
            .env("SOURCE_DATE_EPOCH", FIXED_TIME)
            .args([
                "-q",
                "-F",
                "-t",
                "ext4",
                "-b",
                &BLOCK_SIZE.to_string(),
                "-I",
                INODE_BYTES,
                "-m",
                "0",
                "-o",
                "Linux",
                "-U",
                &uuid,
                "-N",
                &(files + EXTRA_INODES).to_string(),
                "-E",
                &format!(
                    "lazy_itable_init=0,lazy_journal_init=0,nodiscard,root_owner=0:0,hash_seed={uuid}"
                ),
                "-d",
                ROOTFS,
                OUTPUT_DEVICE,
                &(output_bytes / BLOCK_SIZE).to_string(),
            ]),
    )?;
    File::open(OUTPUT_DEVICE)?.sync_all()?;
    let report = Report {
        request,
        output_bytes,
    };
    println!(
        "{}{}",
        console::BUILDER_RESULT,
        serde_json::to_string(&report)?
    );
    Ok(())
}

// The UUID made of the first 32 hex digits of the image's manifest digest.
fn filesystem_uuid(image: &ContentDigest) -> Result<Uuid> {
    Uuid::try_parse(&image.hex()[..32])
        .map_err(|error| Error::internal("the manifest digest is not hex").with_source(error))
}

// How many files the tree has, and what their content takes in blocks.
fn measure_tree(path: &Path) -> Result<(u64, u64)> {
    let mut stack = vec![path.to_owned()];
    let mut count = 0;
    let mut bytes = 0u64;
    let mut linked = HashSet::new();
    while let Some(path) = stack.pop() {
        count += 1;
        let metadata = fs::symlink_metadata(&path)?;
        let counted = metadata.nlink() > 1 && !linked.insert((metadata.dev(), metadata.ino()));
        if metadata.is_file() && !counted {
            bytes = bytes
                .checked_add(metadata.len().next_multiple_of(BLOCK_SIZE))
                .ok_or_else(|| Error::internal("materialized size overflow"))?;
        }
        if metadata.is_dir() {
            for entry in fs::read_dir(path)? {
                stack.push(entry?.path());
            }
        }
    }
    Ok((count, bytes))
}

fn filesystem_size(files: u64, data_bytes: u64, capacity: u64) -> Result<u64> {
    // Reserve directory/inode space, a journal, and free blocks for materialization.
    let bytes = files
        .checked_mul(BLOCK_SIZE)
        .and_then(|metadata| data_bytes.checked_add(metadata))
        .and_then(|bytes| bytes.checked_add(bytes / SLACK_DIVISOR))
        .and_then(|bytes| bytes.checked_add(JOURNAL_RESERVE))
        .and_then(|bytes| bytes.checked_next_multiple_of(MIB))
        .map(|bytes| bytes.max(MIN_OUTPUT_BYTES))
        .ok_or_else(|| Error::internal("materialized size overflow"))?;
    if bytes > capacity {
        return Err(Error::invalid(
            "the image's files take more than its layers declared",
        ));
    }
    Ok(bytes)
}

fn status(command: &mut Command) -> Result<()> {
    let mut child = command.stderr(Stdio::piped()).spawn()?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| Error::internal("missing tool stderr"))?;
    let mut tail = Vec::with_capacity(2 * STDERR_LIMIT);
    let mut buffer = [0u8; STDERR_LIMIT];
    loop {
        let count = match stderr.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        tail.extend_from_slice(&buffer[..count]);
        if tail.len() > STDERR_LIMIT {
            let excess = tail.len() - STDERR_LIMIT;
            tail.copy_within(excess.., 0);
            tail.truncate(STDERR_LIMIT);
        }
    }

    let status = child.wait()?;
    // Tool output can contain image-selected filenames. Keep it bounded and
    // escape controls so it cannot add serial protocol records or terminal codes.
    let detail = String::from_utf8_lossy(&tail)
        .trim()
        .escape_debug()
        .to_string();
    if !detail.is_empty() {
        println!("{}{detail}", console::BUILDER_TOOL_STDERR);
    }

    if !status.success() {
        return Err(Error::internal(format!(
            "{} failed: {status}{}",
            command.get_program().to_string_lossy(),
            if detail.is_empty() {
                String::new()
            } else {
                format!(": {detail}")
            }
        )));
    }
    Ok(())
}

fn main() -> ExitCode {
    let request = match read_request() {
        Ok(request) => request,
        Err(error) => {
            // Without an attempt the host cannot match a failure report to a disk.
            eprintln!("capsid-builder failed: {}", error.report());
            return ExitCode::FAILURE;
        }
    };
    let attempt = request.attempt;
    let Err(error) = run(request) else {
        return ExitCode::SUCCESS;
    };
    let failure = match &error {
        Error::Io(error) => ImageFailure::from_io(error, FailureCategory::ConversionFailed),
        error => ImageFailure::new(FailureCategory::ConversionFailed, error.report()),
    };
    if let Ok(report) = serde_json::to_string(&FailureReport { attempt, failure }) {
        eprintln!("{}{report}", console::BUILDER_FAILURE);
    }
    ExitCode::FAILURE
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tool_failure_drains_large_stderr_and_retains_escaped_cause() {
        let Err(error) = status(Command::new("/bin/sh").args([
            "-c",
            "i=0; while [ $i -lt 64 ]; do printf '%4096s' x >&2; i=$((i+1)); done; printf '\\nCAPSID_BUILDER_RESULT:forged\\033[31m\\nno space left on device\\n' >&2; exit 17",
        ])) else {
            panic!("tool failure must retain its cause");
        };
        let error = error.report().to_string();
        assert!(error.contains("exit status: 17"), "{error}");
        assert!(error.contains("no space left on device"), "{error}");
        assert!(error.contains("CAPSID_BUILDER_RESULT:forged"), "{error}");
        assert!(!error.chars().any(char::is_control), "{error:?}");
    }

    #[test]
    fn test_successful_tool_with_stderr_does_not_become_a_failure() -> Result<()> {
        status(Command::new("/bin/sh").args(["-c", "printf 'tool warning\\n' >&2"]))
    }
}
