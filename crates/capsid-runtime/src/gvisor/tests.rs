use std::{fs, os::unix::fs::symlink};

use capsid_core::testing::Result;
use capsid_protocol::boot::Network;

use super::{PROGRAM, PROGRAMS, Sandbox, Volume, Writable, bundle, launcher, programs_digest};

fn sandbox(network: Network) -> Sandbox {
    Sandbox {
        runsc: "/bin/runsc".into(),
        agent: "/assets/capsid-agent".into(),
        image: "/state/gvisor-images/abc".into(),
        writable: Writable::Disk("/state/instances/one/private.ext4".into()),
        volumes: vec![Volume {
            usage: "/var/lib/capsid/volumes/data/usage.json".into(),
            backing: "/state/volumes/data/data.ext4".into(),
            target: "/models".to_owned(),
            read_only: true,
        }],
        datasets: Vec::new(),
        channel: "/state/instances/one/channel".into(),
        directory: "/state/attempts/one/gvisor".into(),
        hostname: "web".to_owned(),
        network,
        shared_memory_mib: 64,
        containers_mib: None,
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
            ("/state/instances/one/channel", "/.capsid/channel", "ro"),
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
fn test_another_program_beside_runsc_makes_another_digest() -> Result {
    let directory = tempfile::tempdir()?;
    let runsc = directory.path().join(PROGRAM);
    let programs = directory.path().join(PROGRAMS);
    fs::create_dir(&programs)?;
    fs::write(&runsc, b"runsc")?;
    fs::write(programs.join("gvisor-sentry"), b"sentry")?;
    let link = directory.path().join("link");
    symlink(&runsc, &link)?;
    let digest = programs_digest(&link)?;
    assert_eq!(programs_digest(&runsc)?, digest);

    fs::write(programs.join("gvisor-sentry"), b"another sentry")?;
    assert_ne!(programs_digest(&runsc)?, digest);
    Ok(())
}
