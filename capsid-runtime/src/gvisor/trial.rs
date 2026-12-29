use std::{
    fs,
    io::Read as _,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use capsid_core::{Scratch, files};
use capsid_host::wait_bounded;
use serde_json::json;

use crate::{
    Error, Result,
    gvisor::bundle::{CONFIG_FILE, OCI_VERSION},
};

const SCRIPT: &str = include_str!("trial.sh");

const TRIAL_TIMEOUT: Duration = Duration::from_secs(30);

// Finds out whether this host's gVisor can save a sandbox with a stopped
// process and go on from what it saved, which some releases can't. It takes
// root, and empties `directory`.
pub fn try_saving(runsc: &Path, agent: &Path, directory: &Path) -> Result<()> {
    capsid_host::remove_tree(directory)?;
    let directory = Scratch::new(directory);
    let bundle = directory.path().join("bundle");
    for path in [
        directory.path(),
        &directory.path().join("state"),
        &directory.path().join("saved"),
        &bundle,
        &bundle.join("root"),
    ] {
        files::private_directory(path)?;
    }

    let config = json!({
        "ociVersion": OCI_VERSION,
        "process": {
            "user": {"uid": 0, "gid": 0},
            "args": ["/agent", "hold"],
            "cwd": "/",
            "noNewPrivileges": true,
        },
        "root": {"path": "root", "readonly": true},
        "mounts": [
            {"destination": "/proc", "type": "proc", "source": "proc"},
            {
                "destination": "/agent", "type": "bind", "source": agent,
                "options": ["bind", "ro"],
            },
        ],
        "linux": {
            "namespaces": [
                {"type": "pid"},
                {"type": "ipc"},
                {"type": "uts"},
                {"type": "mount"},
                {"type": "network"},
            ],
        },
    });
    fs::write(bundle.join(CONFIG_FILE), serde_json::to_vec(&config)?)?;
    let mut trial = Command::new("unshare")
        .args(["--mount", "--pid", "--fork", "--kill-child", "--mount-proc"])
        .args(["sh", "-c", SCRIPT, "sh"])
        .args([runsc, directory.path()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let status = wait_bounded(&mut trial, TRIAL_TIMEOUT)?
        .ok_or_else(|| Error::timed_out("saving and restoring a sandbox took too long"))?;
    if status.success() {
        return Ok(());
    }

    let mut output = String::new();
    if let Some(mut stderr) = trial.stderr.take() {
        stderr.read_to_string(&mut output)?;
    }
    Err(Error::unsupported(format!(
        "saving and restoring a sandbox failed: {}",
        output.trim()
    )))
}
