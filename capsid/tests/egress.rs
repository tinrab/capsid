mod testing;

use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use capsid_core::testing::Result;
use capsid_preparation::testing::guest_assets;

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn cli(socket: &Path, args: &[&str]) -> io::Result<Output> {
    Command::new(env!("CARGO_BIN_EXE_capsid"))
        .arg("--socket")
        .arg(socket)
        .args(["--json", "egress"])
        .args(args)
        .output()
}

fn successful(output: Output) -> Result<Value> {
    if !output.status.success() {
        return Err(format!(
            "egress command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(serde_json::from_slice(&output.stdout)?)
}

#[test]
fn test_catalogue_commands_preserve_pins_and_replay_through_the_daemon() -> Result {
    let root = tempfile::tempdir()?;
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    // Catalogue administration launches no VM.
    let binaries = testing::tools(root.path())?;
    let assets = guest_assets(&root.path().join("assets"))?;
    let state = root.path().join("node");
    let socket = root.path().join("api.sock");
    let log = root.path().join("daemon.log");
    let mut daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_capsid"))
            .arg("--socket")
            .arg(&socket)
            .args(["daemon", "--state-dir"])
            .arg(&state)
            .arg("--diagnostic-unjailed")
            .arg("--guest-assets")
            .arg(&assets)
            .env("PATH", &binaries)
            .stdout(Stdio::null())
            .stderr(fs::File::create(&log)?)
            .spawn()?,
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if cli(&socket, &["ls"])?.status.success() {
            break;
        }
        if daemon.0.try_wait()?.is_some() || Instant::now() >= deadline {
            return Err(format!(
                "catalogue daemon did not start: {}",
                fs::read_to_string(&log)?
            )
            .into());
        }
        thread::sleep(Duration::from_millis(20));
    }
    let definition = root.path().join("policy.json");
    let spec = json!({
        "kind":"policy", "spec":{
            "permissions":[{"destination":{"host":"example.com","port":443},"operation":"connect"}],
            "limits":{"concurrent":2,"requests":10,"bytes":1024,"lifetime_seconds":60,"idle_seconds":10}
        }
    });
    fs::write(&definition, serde_json::to_vec(&spec)?)?;
    let definition = definition.to_str().ok_or("non-UTF8 fixture path")?;
    let request = capsid_model::RequestId::new().to_string();
    let first = successful(cli(
        &socket,
        &[
            "put",
            "agent",
            "--file",
            definition,
            "--request-id",
            &request,
        ],
    )?)?;
    assert_eq!(successful(cli(&socket, &["inspect", "agent"])?)?, first);
    let reference = format!(
        "{}:{}",
        first["reference"]["id"]
            .as_str()
            .ok_or("missing identity")?,
        first["reference"]["revision"]
    );
    let second = successful(cli(
        &socket,
        &["put", "agent", "--file", definition, "--expect", &reference],
    )?)?;
    assert_eq!(second["reference"]["revision"], 2);
    assert_eq!(
        successful(cli(
            &socket,
            &[
                "put",
                "agent",
                "--file",
                definition,
                "--request-id",
                &request
            ]
        )?)?,
        first
    );
    assert_eq!(successful(cli(&socket, &["inspect", "agent"])?)?, second);
    assert!(!cli(&socket, &["rm", &reference])?.status.success());
    let current = format!(
        "{}:2",
        first["reference"]["id"]
            .as_str()
            .ok_or("missing identity")?
    );
    successful(cli(&socket, &["rm", &current])?)?;
    assert_eq!(successful(cli(&socket, &["ls"])?)?, json!([]));
    assert_eq!(successful(cli(&socket, &["inspect", &reference])?)?, first);
    Ok(())
}
