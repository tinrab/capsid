use std::{fs::File, io};

use super::*;
use crate::testing::Result;

#[test]
fn test_termination_inspection_failure_does_not_certify_a_live_process_dead() -> Result {
    const CHILD: &str = "CAPSID_TEST_TERMINATION_FD_LIMIT";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "tests::test_termination_inspection_failure_does_not_certify_a_live_process_dead",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()?;
        assert!(output.status.success(), "{output:?}");
        return Ok(());
    }
    // Only this isolated test process lowers its descriptor limit.
    let mut child = std::process::Command::new("sleep").arg("60").spawn()?;
    let result = (|| -> io::Result<()> {
        let identity = process_identity(child.id())?;
        let previous = rustix::process::getrlimit(rustix::process::Resource::Nofile);
        rustix::process::setrlimit(
            rustix::process::Resource::Nofile,
            rustix::process::Rlimit {
                current: Some(64),
                ..previous
            },
        )?;
        let mut descriptors = Vec::new();
        loop {
            match File::open("/dev/null") {
                Ok(fd) => descriptors.push(fd),
                Err(error)
                    if error.raw_os_error() == Some(rustix::io::Errno::MFILE.raw_os_error()) =>
                {
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        // pidfd_open takes the last free slot. Inspecting /proc must fail
        // with EMFILE, rather than report death or return success.
        drop(descriptors.pop());
        let termination = terminate_process(&identity);
        drop(descriptors);
        rustix::process::setrlimit(rustix::process::Resource::Nofile, previous)?;
        if termination.err().and_then(|error| error.raw_os_error())
            != Some(rustix::io::Errno::MFILE.raw_os_error())
            || !process_is_live(&identity)?
        {
            return Err(io::Error::other(
                "inspection failure was not propagated for the live child",
            ));
        }
        Ok(())
    })();
    child.kill()?;
    child.wait()?;
    Ok(result?)
}

#[test]
fn test_a_cloned_file_matches_its_source_keeps_holes_and_stays_independent() -> Result {
    use std::{
        io::{Seek, SeekFrom, Write},
        os::unix::fs::MetadataExt,
    };

    let directory = tempfile::tempdir()?;
    let source_path = directory.path().join("source");
    let mut source = File::create(&source_path)?;
    source.write_all(b"head")?;
    source.seek(SeekFrom::Start(64 * 1024 * 1024))?;
    source.write_all(b"tail")?;
    source.sync_all()?;
    let source = File::open(&source_path)?;
    let target_path = directory.path().join("target");
    let target = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&target_path)?;
    clone_file(&source, &target)?;
    assert_eq!(std::fs::read(&target_path)?, std::fs::read(&source_path)?);
    assert!(target.metadata()?.blocks() * 512 < 16 * 1024 * 1024);
    std::fs::write(&target_path, b"changed")?;
    assert!(std::fs::read(&source_path)?.starts_with(b"head"));
    Ok(())
}
