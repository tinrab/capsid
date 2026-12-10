use std::path::PathBuf;

use capsid_core::testing::Result;
use capsid_protocol::boot::Network;

use super::{Gpus, Sandbox, Volume, Writable, bundle, launcher};

fn sandbox(network: Network) -> Sandbox {
    Sandbox {
        datasets: Vec::new(),
        runsc: "/bin/runsc".into(),
        agent: "/assets/capsid-agent".into(),
        image: "/state/gvisor-images/abc".into(),
        writable: Writable::Disk("/state/instances/one/private.ext4".into()),
        volumes: vec![Volume {
            backing: "/state/volumes/data/data.ext4".into(),
            target: "/models".to_owned(),
            read_only: true,
        }],
        channel: "/state/instances/one/channel".into(),
        directory: "/state/attempts/one/gvisor".into(),
        hostname: "web".to_owned(),
        network,
        shared_memory_mib: 64,
        gpus: None,
    }
}

#[test]
fn test_a_sandbox_sees_only_its_own_directories_and_runs_the_agent() -> Result {
    let config = bundle::config(&sandbox(Network::Isolated))?;
    assert_eq!(
        config["process"]["args"],
        serde_json::json!(["/.capsid/agent"])
    );
    assert_eq!(config["process"]["noNewPrivileges"], true);
    let binds: Vec<_> = config["mounts"]
        .as_array()
        .ok_or("missing mounts")?
        .iter()
        .filter(|mount| mount["type"] == "bind")
        .map(|mount| {
            (
                mount["source"].as_str().unwrap_or_default(),
                mount["destination"].as_str().unwrap_or_default(),
                mount["options"][3].as_str().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        binds,
        [
            ("/assets/capsid-agent", "/.capsid/agent", "ro"),
            ("/state/instances/one/channel", "/.capsid/channel", "rw"),
            (
                "/state/attempts/one/gvisor/disk/data",
                "/.capsid/data",
                "rw"
            ),
            (
                "/state/attempts/one/gvisor/disk/upper",
                "/.capsid/upper",
                "ro"
            ),
            ("/state/attempts/one/gvisor/volume-0", "/models", "ro"),
        ]
    );
    Ok(())
}

#[test]
fn test_only_a_networked_sandbox_joins_the_launchers_network() -> Result {
    let joined = |network| -> Result<_> {
        let sandbox = sandbox(network);
        let arguments = launcher::arguments(&sandbox);
        let config = bundle::config(&sandbox)?;
        Ok((
            arguments[1].to_string_lossy().into_owned(),
            config["linux"]["namespaces"][4].get("path").is_some(),
        ))
    };
    assert_eq!(
        joined(Network::Isolated)?,
        ("--network=none".to_owned(), false)
    );
    assert_eq!(
        joined(Network::Egress)?,
        ("--network=sandbox".to_owned(), true)
    );
    assert_eq!(
        joined(Network::Private)?,
        ("--network=sandbox".to_owned(), true)
    );
    Ok(())
}

#[test]
fn test_an_unjailed_sandbox_keeps_its_files_in_its_directory() {
    let mut sandbox = sandbox(Network::Isolated);
    sandbox.writable = Writable::Directory("/state/instances/one/writable".into());
    assert_eq!(
        sandbox.upper(),
        PathBuf::from("/state/instances/one/writable/upper")
    );
}

#[test]
fn test_a_sandbox_with_a_gpu_gets_its_device_and_the_drivers_libraries() -> Result {
    let mut sandbox = sandbox(Network::Isolated);
    let plain = launcher::arguments(&sandbox);
    assert!(!plain.iter().any(|argument| argument == "--nvproxy"));
    let config = bundle::config(&sandbox)?;
    assert_eq!(config["linux"]["devices"], serde_json::json!([]));
    assert_eq!(config["process"]["env"], serde_json::json!([]));

    sandbox.gpus = Some(Gpus {
        nodes: vec!["/dev/null".into()],
        libraries: "/state/gpu-drivers/580.196.11".into(),
        abi: "580.196.11".to_owned(),
    });
    let arguments = launcher::arguments(&sandbox);
    let position = |name: &str| arguments.iter().position(|argument| argument == name);
    assert!(position("--nvproxy") < position("run"));
    assert!(position("--nvproxy-driver-version=580.196.11") < position("run"));
    let config = bundle::config(&sandbox)?;
    let device = &config["linux"]["devices"][0];
    assert_eq!(
        (&device["path"], &device["major"], &device["minor"]),
        (&"/dev/null".into(), &1.into(), &3.into())
    );
    assert!(
        config["mounts"]
            .as_array()
            .ok_or("missing mounts")?
            .iter()
            .any(|mount| {
                mount["destination"] == "/.capsid/nvidia" && mount["options"][3] == "ro"
            })
    );
    Ok(())
}
