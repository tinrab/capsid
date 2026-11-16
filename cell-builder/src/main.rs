use std::{
    collections::HashSet,
    fs::{self, File},
    io::{self, Read},
    num::ParseIntError,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
    time::{Duration, Instant},
};

use cell_image::{
    ImageLimits, VerifiedImage,
    builder::{
        BLOCK_SIZE, BUILDER_PORT, BUILDER_PROTOCOL_VERSION, BuildOutcome, BuilderAction,
        BuilderDecision, BuilderFailure, BuilderResolution, BuilderResult, MIN_OUTPUT_MIB,
        PREPARER,
    },
    failure::{FailureCategory, ImageFailure},
    unpack_transport,
};
use cell_protocol::{read_frame, write_frame};
use clap::Parser;
use thiserror::Error;
use vsock::{VMADDR_CID_ANY, VsockListener};

#[derive(Debug, Error)]
enum BuilderError {
    #[error(transparent)]
    Image(#[from] cell_image::ImageError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("invalid builder output capacity: {0}")]
    Capacity(#[source] ParseIntError),
    #[error("{0}")]
    Rejected(&'static str),
}

#[derive(Parser)]
struct Arguments {
    #[arg(long)]
    archive: PathBuf,
    #[arg(long)]
    reference: Option<String>,
}

fn run(arguments: Arguments) -> Result<(), BuilderError> {
    let command_line = fs::read_to_string("/proc/cmdline")?;
    let attempt = command_line
        .split_whitespace()
        .find_map(|word| word.strip_prefix("cell.builder="));
    let Some(attempt) = attempt else {
        return Err(BuilderError::Rejected(
            "cell-builder can run only inside its managed builder guest",
        ));
    };
    if !fs::metadata("/dev/vdd")?.file_type().is_block_device() {
        return Err(BuilderError::Rejected(
            "builder output is not its assigned block device",
        ));
    }

    let limits = ImageLimits::default();
    if fs::metadata(&arguments.archive)?.len() > limits.source_bytes {
        return Err(BuilderError::Rejected(
            "OCI archive exceeds source byte limit",
        ));
    }

    let layout = Path::new("/work/oci");
    unpack_transport(File::open(&arguments.archive)?, layout, &limits)?;
    let image = VerifiedImage::load(layout, arguments.reference.as_deref(), &limits)?;
    let resolution = BuilderResolution {
        schema_version: BUILDER_PROTOCOL_VERSION,
        attempt: attempt.to_owned(),
        manifest: image.manifest.clone(),
        defaults: image.defaults.clone(),
    };
    let action = decide(&resolution)?;
    if matches!(action, BuilderAction::Reuse) {
        return report(resolution, BuildOutcome::Reused);
    }

    image.select_for_unpack(layout)?;
    // Runtime bundle generation resolves users during conversion. Only materialize
    // files here; the application guest owns identity resolution at launch.
    println!("CELL_BUILDER_MATERIALIZING");
    status(Command::new("/sbin/umoci").args([
        "raw",
        "unpack",
        "--image",
        "/work/oci:cell",
        "/work/rootfs",
    ]))?;
    let root = Path::new("/work/rootfs");
    let (count, data_bytes) = measure_tree(root, limits.files)?;
    let capacity = fs::read_to_string("/sys/class/block/vdd/size")?
        .trim()
        .parse::<u64>()
        .map_err(BuilderError::Capacity)?
        .checked_mul(512)
        .ok_or(BuilderError::Rejected("builder output capacity overflow"))?;
    let output_bytes = filesystem_size(count, data_bytes, capacity)?;
    status(Command::new("/sbin/mke2fs").args([
        "-q",
        "-F",
        "-t",
        "ext4",
        "-b",
        &BLOCK_SIZE.to_string(),
        "-N",
        &(count + 16).to_string(),
        "-E",
        "lazy_itable_init=0,lazy_journal_init=0",
        "-d",
        "/work/rootfs",
        "/dev/vdd",
        &(output_bytes / BLOCK_SIZE).to_string(),
    ]))?;
    File::open("/dev/vdd")?.sync_all()?;
    report(
        resolution,
        BuildOutcome::Materialized {
            output_bytes,
            files: count,
        },
    )
}

fn report(resolution: BuilderResolution, outcome: BuildOutcome) -> Result<(), BuilderError> {
    let result = BuilderResult {
        resolution,
        outcome,
        preparer: PREPARER.to_owned(),
    };
    println!("CELL_BUILDER_RESULT:{}", serde_json::to_string(&result)?);
    Ok(())
}

fn decide(resolution: &BuilderResolution) -> Result<BuilderAction, BuilderError> {
    let listener = VsockListener::bind_with_cid_port(VMADDR_CID_ANY, BUILDER_PORT)?;
    listener.set_nonblocking(true)?;
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(10))
            }
            Err(error) => return Err(error.into()),
        }
    };
    stream.set_read_timeout(Some(Duration::from_secs(60)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    write_frame(&mut stream, resolution)?;
    let decision: BuilderDecision = read_frame(&mut stream)?;
    if decision.schema_version != BUILDER_PROTOCOL_VERSION || decision.attempt != resolution.attempt
    {
        return Err(BuilderError::Rejected(
            "builder decision has the wrong version or attempt",
        ));
    }
    Ok(decision.action)
}

fn measure_tree(path: &Path, limit: u64) -> io::Result<(u64, u64)> {
    let mut stack = vec![path.to_owned()];
    let mut count = 0;
    let mut bytes = 0u64;
    let mut inodes = HashSet::new();
    while let Some(path) = stack.pop() {
        count += 1;
        if count > limit {
            return Err(io::Error::other("materialized file count limit exceeded"));
        }

        let metadata = fs::symlink_metadata(&path)?;
        if metadata.is_file() && inodes.insert((metadata.dev(), metadata.ino())) {
            bytes = bytes
                .checked_add(metadata.len().div_ceil(BLOCK_SIZE) * BLOCK_SIZE)
                .ok_or_else(|| io::Error::other("materialized size overflow"))?;
        }
        if metadata.is_dir() {
            for entry in fs::read_dir(path)? {
                stack.push(entry?.path());
            }
        }
    }
    Ok((count, bytes))
}

fn filesystem_size(files: u64, data_bytes: u64, capacity: u64) -> io::Result<u64> {
    // Reserve directory/inode space, a journal, and free blocks for materialization.
    let bytes = files
        .checked_mul(BLOCK_SIZE)
        .and_then(|metadata| data_bytes.checked_add(metadata))
        .and_then(|bytes| bytes.checked_add(bytes / 4))
        .and_then(|bytes| bytes.checked_add(16 * 1024 * 1024))
        .and_then(|bytes| bytes.checked_add(1024 * 1024 - 1))
        .map(|bytes| (bytes / (1024 * 1024) * 1024 * 1024).max(MIN_OUTPUT_MIB * 1024 * 1024))
        .ok_or_else(|| io::Error::other("materialized size overflow"))?;
    if bytes > capacity {
        return Err(io::Error::other(
            "materialized filesystem exceeds output disk limit",
        ));
    }
    Ok(bytes)
}

fn status(command: &mut Command) -> io::Result<()> {
    const STDERR_LIMIT: usize = 4096;
    let mut child = command.stderr(Stdio::piped()).spawn()?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("missing tool stderr"))?;
    let mut tail = Vec::with_capacity(2 * STDERR_LIMIT);
    let mut buffer = [0u8; STDERR_LIMIT];
    loop {
        let count = match stderr.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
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
        println!("CELL_BUILDER_TOOL_STDERR:{detail}");
    }

    if !status.success() {
        return Err(io::Error::other(format!(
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
    match run(Arguments::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let failure = match &error {
                BuilderError::Image(error) => {
                    let category = match error {
                        cell_image::ImageError::UnsupportedPlatform(_) => {
                            FailureCategory::GuestIncompatible
                        }
                        cell_image::ImageError::Invalid(_)
                        | cell_image::ImageError::Json(_)
                        | cell_image::ImageError::Spec(_) => FailureCategory::InvalidInput,
                        cell_image::ImageError::Io(error) => match error.kind() {
                            io::ErrorKind::InvalidData
                            | io::ErrorKind::InvalidInput
                            | io::ErrorKind::UnexpectedEof => FailureCategory::InvalidInput,
                            io::ErrorKind::StorageFull | io::ErrorKind::OutOfMemory => {
                                FailureCategory::ResourceLimit
                            }
                            _ => FailureCategory::ConversionFailed,
                        },
                    };
                    ImageFailure::new(category, error)
                }
                BuilderError::Io(error) => {
                    ImageFailure::from_io(error, FailureCategory::ConversionFailed)
                }
                error => ImageFailure::new(FailureCategory::ConversionFailed, error),
            };
            if let Ok(command_line) = fs::read_to_string("/proc/cmdline")
                && let Some(attempt) = command_line
                    .split_whitespace()
                    .find_map(|word| word.strip_prefix("cell.builder="))
                && let Ok(report) = serde_json::to_string(&BuilderFailure {
                    schema_version: 1,
                    attempt: attempt.to_owned(),
                    failure,
                })
            {
                eprintln!("CELL_BUILDER_FAILURE:{report}");
            }
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tool_failure_drains_large_stderr_and_retains_bounded_escaped_cause() {
        let Err(error) = status(Command::new("/bin/sh").args([
            "-c",
            "i=0; while [ $i -lt 64 ]; do printf '%4096s' x >&2; i=$((i+1)); done; printf '\\nCELL_BUILDER_RESULT:forged\\033[31m\\nno space left on device\\n' >&2; exit 17",
        ])) else {
            panic!("tool failure must retain its cause");
        };
        let error = error.to_string();
        assert!(error.contains("exit status: 17"), "{error}");
        assert!(error.contains("no space left on device"), "{error}");
        assert!(error.contains("CELL_BUILDER_RESULT:forged"), "{error}");
        assert!(error.len() < 17_000, "{}", error.len());
        assert!(!error.chars().any(char::is_control), "{error:?}");
    }

    #[test]
    fn test_successful_tool_with_stderr_does_not_become_a_failure() -> io::Result<()> {
        status(Command::new("/bin/sh").args(["-c", "printf 'tool warning\\n' >&2"]))
    }

    #[test]
    fn test_filesystem_sizing_compacts_small_images_and_rejects_capacity_overflow() -> io::Result<()>
    {
        let capacity = 512 * 1024 * 1024;
        assert_eq!(
            filesystem_size(20, 2 * 1024 * 1024, capacity)?,
            32 * 1024 * 1024
        );
        assert!(filesystem_size(100_000, 100 * 1024 * 1024, capacity).is_err());
        assert!(filesystem_size(u64::MAX, 0, capacity).is_err());
        assert!(filesystem_size(1, u64::MAX, capacity).is_err());
        Ok(())
    }
}
