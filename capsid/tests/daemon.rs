mod testing;

use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use capsid_core::testing::Result;
use capsid_preparation::testing::guest_assets;

#[test]
fn test_existing_regular_file_is_rejected_without_replacing_it() -> Result {
    let root = tempfile::tempdir()?;
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    // The tools let the actual daemon reach the socket-ownership boundary.
    let binaries = testing::tools(root.path())?;
    let assets = guest_assets(&root.path().join("assets"))?;
    let socket = root.path().join("api.sock");
    fs::write(&socket, b"operator data")?;
    let inode = fs::metadata(&socket)?.ino();
    let mut child = Command::new(env!("CARGO_BIN_EXE_capsid"))
        .arg("--socket")
        .arg(&socket)
        .args(["daemon", "--state-dir"])
        .arg(root.path())
        .arg("--diagnostic-unjailed")
        .arg("--guest-assets")
        .arg(&assets)
        .env("PATH", &binaries)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while child.try_wait()?.is_none() {
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            return Err("daemon served instead of rejecting an existing regular file".into());
        }
        thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output()?;
    // A path that isn't the daemon's socket is refused as permission_denied.
    assert_eq!(output.status.code(), Some(9));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("is not a socket owned by its user"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(fs::metadata(&socket)?.ino(), inode);
    assert_eq!(fs::read(&socket)?, b"operator data");
    Ok(())
}
