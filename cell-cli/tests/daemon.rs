//! Verify that local setup cannot delete a regular file selected as a socket path.

#![cfg(target_os = "linux")]

use std::{
    error::Error,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

#[test]
fn existing_regular_file_is_rejected_without_replacing_it() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    let binaries = root.path().join("bin");
    fs::create_dir(&binaries)?;
    // No VM is launched in this test. These paths satisfy host tool selection so
    // the actual daemon reaches the socket-ownership boundary.
    for name in ["firecracker", "jailer"] {
        fs::write(binaries.join(name), b"unused tool fixture")?;
    }
    let socket = root.path().join("api.sock");
    fs::write(&socket, b"operator data")?;
    let inode = fs::metadata(&socket)?.ino();
    let mut child = Command::new(env!("CARGO_BIN_EXE_cell"))
        .arg("--socket")
        .arg(&socket)
        .args(["daemon", "--state-dir"])
        .arg(root.path())
        .arg("--diagnostic-unjailed")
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
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("not an owned Unix socket"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(fs::metadata(&socket)?.ino(), inode);
    assert_eq!(fs::read(&socket)?, b"operator data");
    Ok(())
}
