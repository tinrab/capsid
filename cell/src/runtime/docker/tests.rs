use std::{error::Error, path::Path};

use bollard::models::MountType;

use super::{Docker, INSTANCE_LABEL, ROOT_LABEL, spec};
use crate::{
    domain::{AttemptId, InstanceId, InstanceSpec, ResourceLimits, Runtime},
    runtime::RuntimeConfig,
    supervisor::{Purpose, RuntimeMode, SupervisorConfig},
};

fn config(docker: &Docker) -> SupervisorConfig {
    SupervisorConfig {
        restricted_context: None,
        template: None,
        restore: None,
        startup_workspaces: Vec::new(),
        private_context: None,
        publisher: None,
        require_existing_disk: false,
        purpose: Purpose::Application,
        network: Default::default(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        spec: InstanceSpec {
            runtime: Runtime::Docker,
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: Default::default(),
            ledgers: Default::default(),
            children: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            name: "web".to_owned(),
            image: "unused".to_owned(),
            argv: vec!["/bin/server".to_owned(), "/host/secret".to_owned()],
            env: [("HOST_PATH".to_owned(), "/etc/shadow".to_owned())].into(),
            process: Default::default(),
            resources: ResourceLimits {
                vcpus: 2,
                memory_mib: 256,
                writable_mib: 64,
            },
        },
        mode: RuntimeMode::DiagnosticUnjailed,
        runtime: RuntimeConfig::Docker(docker.clone()),
    }
}

#[test]
fn containers_run_the_agent_without_a_network_and_with_only_host_selected_mounts()
-> Result<(), Box<dyn Error>> {
    let docker = Docker {
        socket: "/run/docker.sock".into(),
        agent: "/assets/cell-agent".into(),
    };
    let config = config(&docker);
    let body = spec(
        Path::new("/state"),
        &config,
        &docker,
        "sha256:abc",
        Path::new("/state/channel"),
    );
    assert_eq!(body.entrypoint, Some(vec!["/.cell/agent".to_owned()]));
    assert_eq!(body.cmd, Some(Vec::new()));
    assert_eq!(body.user.as_deref(), Some("0:0"));
    assert_eq!(body.env, Some(Vec::new()));
    assert_eq!(body.network_disabled, Some(true));
    let labels = body.labels.ok_or("missing labels")?;
    assert_eq!(
        labels.get(INSTANCE_LABEL),
        Some(&config.instance.to_string())
    );
    assert_eq!(labels.get(ROOT_LABEL).map(String::as_str), Some("/state"));
    let host = body.host_config.ok_or("missing host configuration")?;
    assert_eq!(host.network_mode.as_deref(), Some("none"));
    assert_eq!(host.nano_cpus, Some(2_000_000_000));
    assert_eq!(host.memory, Some(256 * 1024 * 1024));
    assert_eq!(host.memory_swap, host.memory);
    assert_eq!(host.init, Some(false));
    let mounts = host.mounts.ok_or("missing mounts")?;
    let sources: Vec<_> = mounts
        .iter()
        .map(|mount| {
            (
                mount.typ,
                mount.source.clone(),
                mount.target.clone().unwrap_or_default(),
                mount.read_only == Some(true),
            )
        })
        .collect();
    assert_eq!(
        sources,
        [
            (
                Some(MountType::BIND),
                Some("/assets/cell-agent".into()),
                "/.cell/agent".into(),
                true
            ),
            (
                Some(MountType::BIND),
                Some("/state/channel".into()),
                "/.cell/channel".into(),
                false
            ),
            (Some(MountType::VOLUME), None, "/.cell/data".into(), false),
        ]
    );
    Ok(())
}
