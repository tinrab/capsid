use std::{error::Error, io, path::Path};

use bollard::models::MountType;

use super::{Docker, INSTANCE_LABEL, ROOT_LABEL, driver_version, spec};
use crate::{
    domain::{AttemptId, InstanceId, InstanceSpec, Isolation, ResourceLimits, Runtime},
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
            isolation: Default::default(),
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
                gpus: 0,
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
        gvisor: None,
        minimum_isolation: Isolation::Standard,
        gvisor_gpu: None,
        gpus: Vec::new(),
    };
    let config = config(&docker);
    let body = spec(
        Path::new("/state"),
        &config,
        &docker,
        "sha256:abc",
        Path::new("/state/channel"),
    )?;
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
    assert_eq!(host.runtime, None);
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

#[test]
fn gvisor_instances_use_the_probed_runtime_and_are_refused_without_one()
-> Result<(), Box<dyn Error>> {
    let mut docker = Docker {
        socket: "/run/docker.sock".into(),
        agent: "/assets/cell-agent".into(),
        gvisor: Some("runsc-kvm".into()),
        minimum_isolation: Isolation::Standard,
        gvisor_gpu: None,
        gpus: Vec::new(),
    };
    let mut config = config(&docker);
    config.spec.isolation = Isolation::Gvisor;
    let create = |docker: &Docker, config: &SupervisorConfig| {
        spec(
            Path::new("/state"),
            config,
            docker,
            "sha256:abc",
            Path::new("/state/channel"),
        )
    };
    let host = create(&docker, &config)?
        .host_config
        .ok_or("missing host configuration")?;
    assert_eq!(host.runtime.as_deref(), Some("runsc-kvm"));
    assert_eq!(host.network_mode.as_deref(), Some("none"));
    docker.gvisor = None;
    let error = create(&docker, &config)
        .err()
        .ok_or("gvisor without a runtime")?;
    assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    Ok(())
}

#[test]
fn the_host_nvidia_driver_version_comes_from_the_kernel_module_banner() {
    let banner = "NVRM version: NVIDIA UNIX Open Kernel Module for x86_64  615.78.08  \
                  Release Build  (nixbld@)\nGCC version:  gcc version 15.3.0 (GCC)\n";
    assert_eq!(driver_version(banner).as_deref(), Some("615.78.08"));
    assert_eq!(driver_version("no version here\n"), None);
}
