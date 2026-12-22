use std::ffi::OsStr;

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{AttemptId, RuntimeMode};
use capsid_protocol::ContentDigest;

use super::*;

fn firecracker() -> Firecracker {
    Firecracker {
        firecracker: PathBuf::from("/opt/firecracker"),
        jailer: Some(PathBuf::from("/opt/jailer")),
        guest: Guest::new(GuestBundle {
            kernel: ContentDigest::of(b"kernel"),
            runtime: ContentDigest::of(b"runtime"),
        }),
    }
}

fn arguments(command: &Command) -> Vec<&str> {
    command.get_args().filter_map(OsStr::to_str).collect()
}

fn devices<'a>(arguments: &[&'a str]) -> &'a str {
    arguments
        .windows(2)
        .find(|pair| pair[0] == "--devices")
        .map_or("", |pair| pair[1])
}

#[test]
fn test_a_confined_vmm_runs_through_the_confine_task_with_the_jailed_paths() -> Result {
    let state = StateRoot::new("/var/lib/capsid");
    let root = Path::new("/var/lib/capsid/attempts/a/vm");
    let files = VmmFiles {
        api_socket: true,
        config_file: true,
        tap: true,
    };
    let command =
        firecracker().command(&state, RuntimeMode::Confined, AttemptId::new(), root, files)?;
    let arguments = arguments(&command);
    let program = arguments
        .iter()
        .position(|argument| *argument == "--")
        .unwrap_or(0);
    assert_eq!(arguments[..2], ["internal", "confine"]);
    assert!(
        arguments
            .windows(2)
            .any(|pair| pair == ["--root", "/var/lib/capsid/attempts/a/vm"])
    );
    let devices = devices(&arguments[..program]);
    assert!(devices.starts_with("kvm,null,urandom,net/tun"), "{devices}");
    assert_eq!(
        arguments[program + 1..],
        [
            "/opt/firecracker",
            "--api-sock",
            "/api.sock",
            "--config-file",
            "/config.json"
        ]
    );
    Ok(())
}

#[test]
fn test_a_confined_vmm_without_a_network_gets_no_tun_device() -> Result {
    let files = VmmFiles {
        api_socket: true,
        config_file: true,
        tap: false,
    };
    let command = firecracker().command(
        &StateRoot::new("/var/lib/capsid"),
        RuntimeMode::Confined,
        AttemptId::new(),
        Path::new("/var/lib/capsid/attempts/a/vm"),
        files,
    )?;
    let arguments = arguments(&command);
    assert!(!devices(&arguments).split(',').any(|device| device == TUN));
    Ok(())
}

#[test]
fn test_a_jailed_vmm_runs_through_the_jailer_with_the_same_paths() -> Result {
    let state = StateRoot::new("/var/lib/capsid");
    let files = VmmFiles {
        api_socket: false,
        config_file: true,
        tap: false,
    };
    let command = firecracker().command(
        &state,
        RuntimeMode::Jailed,
        AttemptId::new(),
        Path::new("/unused"),
        files,
    )?;
    assert_eq!(command.get_program(), "/opt/jailer");
    let arguments = arguments(&command);
    assert!(arguments.ends_with(&["--", "--no-api", "--config-file", "/config.json"]));
    Ok(())
}
