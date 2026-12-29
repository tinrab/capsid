use std::{
    fs::{self, File, OpenOptions, Permissions},
    os::unix::fs::{PermissionsExt, chown},
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

use capsid_core::{files, thread::JoinExt as _};
use capsid_disk::{self as disk, Ext4};
use capsid_error::{Error, Result};
use capsid_host::{ImageWorkDir, StateRoot, output};
use capsid_image::Blobs;
use capsid_model::{AttemptId, RuntimeMode, image::ObjectSpec, logs::RetainedLog};
use capsid_protocol::{
    ContentDigest,
    builder::{
        BLOCK_SIZE, FailureReport, INPUT_LAYOUT, INPUT_REQUEST, LAYOUT_REFERENCE, Report, Request,
        VERSION,
    },
    console,
    image::{FailureCategory, ImageFailure},
    volume::Format,
};
use capsid_runtime::firecracker::{
    APPLICATION_DISK, CONFIG, Drive, KERNEL, RUNTIME_DISK, VSOCK_SOCKET, VmConfig, VmmFiles,
    guest_path,
};

use crate::disk::{GUEST_MEMORY_MIB, Job, Outcome, VCPUS, room::Disks, vm_directory};

const INPUT_DISK: &str = "input.ext4";

const WORK_DISK: &str = "work.ext4";

// An image can be tens of thousands of small files, which run out of inodes at
// mke2fs's ratio.
const WORK_BYTES_PER_INODE: u32 = 4096;

// The helper process that runs one builder VM to its end.
pub fn run_maker(root: &StateRoot, id: AttemptId) -> Result<()> {
    let work = root.image_work_of(id);
    let job: Job = capsid_host::read_json(&work.request())?;
    let result = work.result();
    let disks = Disks::of(&job.image);
    let builder = Builder {
        root,
        id,
        vm: vm_directory(root, job.mode, id),
        deadline: Instant::now() + disks.timeout(),
        work,
        job,
        disks,
    };
    let outcome = match builder.make() {
        Ok(disk) => Outcome::Made { disk },
        Err(error) => Outcome::Failed {
            failure: error.image_failure(FailureCategory::ConversionFailed),
        },
    };
    Ok(capsid_host::atomic_json(&result, &outcome)?)
}

struct Builder<'a> {
    root: &'a StateRoot,

    id: AttemptId,

    work: ImageWorkDir,

    job: Job,

    vm: PathBuf,

    disks: Disks,

    deadline: Instant,
}

impl Builder<'_> {
    fn make(&self) -> Result<ObjectSpec> {
        self.stage()?;
        let status = self.run()?;
        let output_bytes = self.report(status)?;
        self.finish(output_bytes)
    }

    fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    fn stage(&self) -> Result<()> {
        files::private_directory(&self.vm)?;
        for (asset, name) in [
            (&self.job.kernel, KERNEL),
            (&self.job.builder_disk, RUNTIME_DISK),
        ] {
            asset.install(&self.vm.join(name))?;
        }

        let input = self.work.input();
        files::private_directory(&input)?;
        capsid_host::atomic_json(&input.join(INPUT_REQUEST), &self.request())?;
        capsid_image::write_layout(
            &Blobs::new(self.root.artifacts()),
            self.job.image.id(),
            &input.join(INPUT_LAYOUT),
            LAYOUT_REFERENCE,
        )?;
        self.format(
            INPUT_DISK,
            self.disks.input,
            &Ext4 {
                source: Some(&input),
                ..Ext4::root()
            },
        )?;
        self.format(
            WORK_DISK,
            self.disks.work,
            &Ext4 {
                format: Format {
                    bytes_per_inode: Some(WORK_BYTES_PER_INODE),
                    ..Format::root()
                },
                source: None,
            },
        )?;
        disk::allocate(&self.vm.join(APPLICATION_DISK), self.disks.output)?;
        for (name, mode) in [
            (INPUT_DISK, 0o444),
            (WORK_DISK, 0o600),
            (APPLICATION_DISK, 0o600),
        ] {
            let path = self.vm.join(name);
            if self.job.mode == RuntimeMode::Jailed {
                capsid_host::chown_nobody(&path)?;
            }

            fs::set_permissions(path, Permissions::from_mode(mode))?;
        }

        VmConfig::new(
            guest_path(KERNEL),
            "",
            VCPUS,
            GUEST_MEMORY_MIB,
            guest_path(VSOCK_SOCKET),
        )
        .drive(Drive::root("runtime", guest_path(RUNTIME_DISK)))
        .drive(Drive::read_only("input", guest_path(INPUT_DISK)))
        .drive(Drive::writable("work", guest_path(WORK_DISK)))
        .drive(Drive::writable("output", guest_path(APPLICATION_DISK)))
        .write(&self.vm.join(CONFIG))?;
        Ok(())
    }

    fn request(&self) -> Request {
        Request {
            version: VERSION,
            attempt: self.id,
            image: self.job.image.id().clone(),
        }
    }

    fn format(&self, name: &str, bytes: u64, filesystem: &Ext4<'_>) -> Result<()> {
        let path = self.vm.join(name);
        disk::allocate(&path, bytes)?;
        let mut command = filesystem.mkfs(&path);
        command.stdin(Stdio::null()).stdout(Stdio::null());
        let diagnostic = output::Diagnostic::of(&mut command)?;
        let status = self.run_to_end(&mut command, "formatting a disk of the builder VM")?;
        if !status.success() {
            return Err(Error::internal(format!(
                "formatting a disk of the builder VM failed: {status}: {}",
                diagnostic.tail()?
            )));
        }
        Ok(())
    }

    fn run_to_end(&self, command: &mut Command, what: &str) -> Result<ExitStatus> {
        let mut child = command.spawn()?;
        let ended = capsid_host::wait_bounded(&mut child, self.remaining());
        let status = capsid_host::reap(&mut child)?;
        ended?
            .map(|_| status)
            .ok_or_else(|| Error::timed_out(format!("{what} took too long")))
    }

    fn run(&self) -> Result<ExitStatus> {
        let mut child = self
            .job
            .firecracker
            .command(
                self.root,
                self.job.mode,
                self.id,
                &self.vm,
                VmmFiles {
                    api_socket: false,
                    config_file: true,
                    tap: false,
                },
            )?
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
            return Err(Error::internal("the builder VM has no output"));
        };
        let capture = output::capture(stdout, stderr, self.work.serial());
        let ended = capsid_host::wait_bounded(&mut child, self.remaining());
        let status = capsid_host::reap(&mut child)?;
        capture.join_named("builder serial collector")??;
        if let Some(failure) = self.reported_failure()? {
            return Err(failure.into());
        }

        ended?
            .map(|_| status)
            .ok_or_else(|| Error::timed_out("making the image's disk took too long"))
    }

    fn serial(&self) -> Result<String> {
        let serial: RetainedLog = capsid_host::read_json(&self.work.serial())?;
        Ok(String::from_utf8_lossy(&serial.bytes).into_owned())
    }

    fn reported_failure(&self) -> Result<Option<ImageFailure>> {
        Ok(self
            .serial()?
            .lines()
            .rev()
            .filter_map(|line| line.strip_prefix(console::BUILDER_FAILURE))
            .filter_map(|line| serde_json::from_str::<FailureReport>(line).ok())
            .find(|report| report.attempt == self.id && report.failure.is_bounded())
            .map(|report| report.failure))
    }

    // The size of the disk that the builder made. The builder read a stranger's
    // files, so what it says is compared with what it was asked for.
    fn report(&self, status: ExitStatus) -> Result<u64> {
        if !status.success() {
            return Err(Error::internal(format!("the builder VM ended: {status}")));
        }

        let serial = self.serial()?;
        let committed = serial
            .lines()
            .any(|line| line.trim() == console::BUILDER_COMMITTED);
        if serial.contains("Kernel panic") || !committed {
            return Err(Error::internal("the builder VM ended without a disk"));
        }

        let reports: Vec<_> = serial
            .lines()
            .filter_map(|line| line.strip_prefix(console::BUILDER_RESULT))
            .collect();
        let [report] = reports.as_slice() else {
            return Err(Error::internal(
                "the builder VM reported no disk, or several",
            ));
        };
        let report: Report = serde_json::from_str(report)?;
        if report.request != self.request() {
            return Err(Error::internal(
                "the builder VM reported the disk of another image",
            ));
        }

        let bytes = report.output_bytes;
        if bytes == 0 || !bytes.is_multiple_of(BLOCK_SIZE) || bytes > self.disks.output {
            return Err(Error::internal("the builder VM reported an invalid size"));
        }
        Ok(bytes)
    }

    // Only the VMM wrote to the disk, and it has ended.
    fn finish(&self, bytes: u64) -> Result<ObjectSpec> {
        let path = self.vm.join(APPLICATION_DISK);
        if self.job.mode == RuntimeMode::Jailed {
            chown(&path, Some(0), Some(0))?;
        }

        let disk = OpenOptions::new().read(true).write(true).open(&path)?;
        disk.set_len(bytes)?;
        disk.sync_all()?;
        Ok(ObjectSpec {
            digest: digest(&path)?,
            bytes,
        })
    }
}

fn digest(path: &Path) -> Result<ContentDigest> {
    Ok(ContentDigest::read(File::open(path)?)?)
}
