use std::{fs::File, io};

use super::*;
use crate::testing::Result;

#[test]
fn test_termination_inspection_failure_does_not_certify_a_live_process_dead() -> Result {
    const CHILD: &str = "CELL_TEST_TERMINATION_FD_LIMIT";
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
