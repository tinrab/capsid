use std::{
    collections::HashSet,
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
    result,
    time::Duration,
};

use capsid_core::{Category, ErrorReport, Failure, io_category, units::MIB};
use capsid_guest::{boot, transport::Transport};
use capsid_image::{ImageLimits, VerifiedImage, unpack_transport};
use capsid_protocol::{
    AttemptId, ContentDigest,
    builder::{
        Action, BLOCK_SIZE, Decision, FailureReport, KERNEL_ARGUMENT, MIN_OUTPUT_MIB, Outcome,
        PREPARER, Report, Resolution, VERSION,
    },
    console,
    image::{FailureCategory, ImageFailure},
    ports, read_frame, write_frame,
};
use clap::Parser;

const DECISION_TIMEOUT: Duration = Duration::from_secs(60);

const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

const OCI_LAYOUT: &str = "/work/oci";

const OCI_IMAGE: &str = "/work/oci:capsid";

const ROOTFS: &str = "/work/rootfs";

const OUTPUT_DEVICE: &str = "/dev/vdd";

const OUTPUT_SECTORS: &str = "/sys/class/block/vdd/size";

const UMOCI: &str = "/sbin/umoci";

const MKE2FS: &str = "/sbin/mke2fs";

// 2100-01-01. The patched mke2fs copies each file's mtime into its atime and
// ctime under fake time, and clamps times after it, so this clamps nothing an
// image holds today.
const FIXED_TIME: &str = "4102444800";

const INODE_BYTES: &str = "256";

const SECTOR_BYTES: u64 = 512;

// Inodes beyond the measured file count, for what mke2fs itself creates, such
// as lost+found.
const EXTRA_INODES: u64 = 16;

// Room for the ext4 journal and allocation metadata of a small image.
const JOURNAL_RESERVE: u64 = 16 * MIB;

// One quarter of the data size is left free for directory growth and block
// allocation slack.
const SLACK_DIVISOR: u64 = 4;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error(transparent)]
    Io(#[from] io::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Image(#[from] capsid_image::Error),

    #[error(transparent)]
    Guest(capsid_guest::Error),
}

impl Error {
    capsid_core::failure_constructors!(pub(crate));

    fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Io(error) => io_category(error),
            Self::Json(_) => Category::InvalidInput,
            Self::Image(error) => error.category(),
            Self::Guest(error) => error.category(),
        }
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}

impl From<capsid_guest::Error> for Error {
    fn from(error: capsid_guest::Error) -> Self {
        match error {
            capsid_guest::Error::Io(error) => Self::Io(error),
            error => Self::Guest(error),
        }
    }
}

type Result<T, E = Error> = result::Result<T, E>;

#[derive(Parser)]
struct Arguments {
    #[arg(long)]
    archive: PathBuf,

    #[arg(long)]
    reference: Option<String>,
}

fn builder_attempt() -> Result<AttemptId> {
    boot::kernel_argument(KERNEL_ARGUMENT)?
        .ok_or_else(|| {
            Error::invalid("capsid-builder can run only inside its managed builder guest")
        })?
        .parse()
        .map_err(|error| Error::invalid("invalid builder attempt").with_source(error))
}

fn run(attempt: AttemptId, arguments: &Arguments) -> Result<()> {
    if !fs::metadata(OUTPUT_DEVICE)?.file_type().is_block_device() {
        return Err(Error::invalid(
            "builder output is not its assigned block device",
        ));
    }

    let limits = ImageLimits::DISK;
    let image = unpack(arguments, &limits)?;
    let resolution = Resolution {
        version: VERSION,
        attempt,
        manifest: image.manifest.clone(),
        defaults: image.defaults.clone(),
    };
    let outcome = match decide(&resolution)? {
        Action::Reuse => Outcome::Reused,
        Action::Materialize => materialize(&image, &limits)?,
    };
    report(resolution, outcome)
}

fn unpack(arguments: &Arguments, limits: &ImageLimits) -> Result<VerifiedImage> {
    if fs::metadata(&arguments.archive)?.len() > limits.source_bytes {
        return Err(Error::invalid("OCI archive exceeds source byte limit"));
    }

    let layout = Path::new(OCI_LAYOUT);
    unpack_transport(File::open(&arguments.archive)?, layout, limits)?;
    Ok(VerifiedImage::load(
        layout,
        arguments.reference.as_deref(),
        limits,
    )?)
}

fn materialize(image: &VerifiedImage, limits: &ImageLimits) -> Result<Outcome> {
    image.select_for_unpack(Path::new(OCI_LAYOUT))?;
    // Runtime bundle generation resolves users during conversion. Only materialize
    // files here; the application guest owns identity resolution at launch.
    println!("{}", console::BUILDER_MATERIALIZING);
    status(Command::new(UMOCI).args(["raw", "unpack", "--image", OCI_IMAGE, ROOTFS]))?;
    let (count, data_bytes) = measure_tree(Path::new(ROOTFS), limits.files)?;
    let capacity = fs::read_to_string(OUTPUT_SECTORS)?
        .trim()
        .parse::<u64>()
        .map_err(|error| Error::internal("invalid builder output capacity").with_source(error))?
        .checked_mul(SECTOR_BYTES)
        .ok_or_else(|| Error::internal("builder output capacity overflow"))?;
    let output_bytes = filesystem_size(count, data_bytes, capacity)?;
    // The same image gives the same disk: the UUID and hash seed come from
    // the image, and fake time keeps the clock out of every timestamp.
    let uuid = filesystem_uuid(&image.manifest);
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
                &(count + EXTRA_INODES).to_string(),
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
    Ok(Outcome::Materialized {
        output_bytes,
        files: count,
    })
}

// The UUID, in its usual form, made of the first 32 hex digits of the image's
// manifest digest.
fn filesystem_uuid(manifest: &ContentDigest) -> String {
    let hex = manifest.hex();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn report(resolution: Resolution, outcome: Outcome) -> Result<()> {
    let result = Report {
        resolution,
        outcome,
        preparer: PREPARER.to_owned(),
    };
    println!(
        "{}{}",
        console::BUILDER_RESULT,
        serde_json::to_string(&result)?
    );
    Ok(())
}

fn decide(resolution: &Resolution) -> Result<Action> {
    let listener = Transport::Vsock.listen(ports::BUILDER)?;
    let mut stream = listener
        .accept_within(DECISION_TIMEOUT)?
        .ok_or_else(|| Error::timed_out("host did not connect for a builder decision"))?;
    stream.set_read_timeout(Some(DECISION_TIMEOUT))?;
    stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
    write_frame(&mut stream, resolution)?;
    let decision: Decision = read_frame(&mut stream)?;
    if decision.version != VERSION || decision.attempt != resolution.attempt {
        return Err(Error::invalid(
            "builder decision has the wrong version or attempt",
        ));
    }
    Ok(decision.action)
}

fn measure_tree(path: &Path, limit: u64) -> Result<(u64, u64)> {
    let mut stack = vec![path.to_owned()];
    let mut count = 0;
    let mut bytes = 0u64;
    let mut inodes = HashSet::new();
    while let Some(path) = stack.pop() {
        count += 1;
        if count > limit {
            return Err(Error::invalid("materialized file count limit exceeded"));
        }

        let metadata = fs::symlink_metadata(&path)?;
        if metadata.is_file() && inodes.insert((metadata.dev(), metadata.ino())) {
            bytes = bytes
                .checked_add(metadata.len().div_ceil(BLOCK_SIZE) * BLOCK_SIZE)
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
        .and_then(|bytes| bytes.checked_add(MIB - 1))
        .map(|bytes| (bytes / MIB * MIB).max(MIN_OUTPUT_MIB * MIB))
        .ok_or_else(|| Error::internal("materialized size overflow"))?;
    if bytes > capacity {
        return Err(Error::invalid(
            "materialized filesystem exceeds output disk limit",
        ));
    }
    Ok(bytes)
}

fn status(command: &mut Command) -> Result<()> {
    const STDERR_LIMIT: usize = 4096;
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
    let arguments = Arguments::parse();
    let attempt = match builder_attempt() {
        Ok(attempt) => attempt,
        Err(error) => {
            // Without an attempt the host cannot match a failure report to a build.
            eprintln!("capsid-builder failed: {}", error.report());
            return ExitCode::FAILURE;
        }
    };
    let Err(error) = run(attempt, &arguments) else {
        return ExitCode::SUCCESS;
    };
    let failure = match &error {
        Error::Image(error) => ImageFailure::new(error.image_category(), error.report()),
        Error::Io(error) => ImageFailure::from_io(error, FailureCategory::ConversionFailed),
        error => ImageFailure::new(FailureCategory::ConversionFailed, error.report()),
    };
    if let Ok(report) = serde_json::to_string(&FailureReport {
        version: VERSION,
        attempt,
        failure,
    }) {
        eprintln!("{}{report}", console::BUILDER_FAILURE);
    }
    ExitCode::FAILURE
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tool_failure_drains_large_stderr_and_retains_bounded_escaped_cause() {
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
        assert!(error.len() < 17_000, "{}", error.len());
        assert!(!error.chars().any(char::is_control), "{error:?}");
    }

    #[test]
    fn test_successful_tool_with_stderr_does_not_become_a_failure() -> Result<()> {
        status(Command::new("/bin/sh").args(["-c", "printf 'tool warning\\n' >&2"]))
    }

    #[test]
    fn test_filesystem_sizing_compacts_small_images_and_rejects_capacity_overflow() -> Result<()> {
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
