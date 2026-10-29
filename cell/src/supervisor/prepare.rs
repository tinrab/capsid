//! VM preparation, writable disk formatting, and volume configuration before boot.

use super::*;

pub(super) fn prepare(
    state: &Path,
    config: &SupervisorConfig,
    claims: &mut crate::disk::DiskClaims,
) -> io::Result<()> {
    let root = vm_root(state, config);
    private_directory(&root)?;
    let image = PreparedImage::load(
        &state
            .join("images")
            .join(&config.spec.image)
            .join("prepared.json"),
    )
    .map_err(io::Error::other)?;
    if !config.spec.mounts.is_empty()
        && matches!(config.purpose, Purpose::Application)
        && image.volume_mount_version != Some(cell_protocol::volume::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support local volumes; rebuild guest assets and prepare the image again",
        ));
    }
    let private_ports = config
        .spec
        .private_network
        .as_ref()
        .is_some_and(|a| !a.provide.is_empty());
    if (!config.spec.published_ports.is_empty() || private_ports)
        && image.tcp_forwarding_version != Some(cell_protocol::forwarding::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support TCP publication; rebuild the guest bundle and reimport or pull the image",
        ));
    }
    if config.spec.process.readiness.as_ref().is_some_and(|probe| {
        matches!(probe, cell_protocol::ReadinessProbe::Http { .. })
            || !config.spec.published_ports.is_empty()
            || private_ports
    }) && image.readiness_version != Some(cell_protocol::readiness::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support monitored readiness and publication gating; rebuild guest assets and prepare a new image",
        ));
    }
    if config.spec.egress != crate::egress::EgressPolicy::None
        && image.egress_version != Some(crate::egress::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support public egress; rebuild the guest bundle and reimport or pull the image",
        ));
    }
    if config.spec.private_network.is_some()
        && image.private_network_version != Some(crate::private_network::VERSION)
    {
        return Err(io::Error::other(
            "image runtime does not support private networking",
        ));
    }
    match (&config.spec.private_network, &config.private_context) {
        (None, None) => {}
        (Some(attachment), Some(context))
            if context.instance == config.instance
                && context.attempt == config.attempt
                && &context.attachment == attachment =>
        {
            context.network.validate_attachment(attachment)?;
        }
        _ => {
            return Err(io::Error::other(
                "private attachment does not match trusted launch context",
            ));
        }
    }
    let tcp_ports = config.spec.tcp_ports()?;
    let assets = match &config.purpose {
        Purpose::Files {
            runtime: Some(runtime),
            ..
        } => {
            runtime.kernel.verify()?;
            runtime.runtime.verify()?;
            Some(runtime)
        }
        _ => None,
    };
    for (source, name) in [
        (
            assets
                .as_ref()
                .map_or(image.kernel.path(), |a| a.kernel.path.as_path()),
            "vmlinux",
        ),
        (
            assets
                .as_ref()
                .map_or(image.runtime.path(), |a| a.runtime.path.as_path()),
            "runtime.ext4",
        ),
        (image.application.path(), "application.ext4"),
    ] {
        let target = root.join(name);
        if !target.exists() {
            match (name, assets) {
                ("vmlinux", Some(assets)) => assets.kernel.install(&target)?,
                ("runtime.ext4", Some(assets)) => assets.runtime.install(&target)?,
                _ => fs::hard_link(source, &target)?,
            }
        }
    }
    let private = state.join("instances").join(config.instance.to_string());
    private_directory(&private)?;
    if config.restore.is_some() {
        crate::checkpoint::restore::prepare(state, config, &root)?;
    }
    let disk = private.join("private.ext4");
    if (config.require_existing_disk || matches!(config.purpose, Purpose::Files { .. }))
        && !disk.try_exists()?
    {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "retained instance writable disk is missing; refusing to create an empty replacement",
        ));
    }
    if !disk.exists()
        && let Some(template) = config.template
    {
        crate::template::files::instantiate(state, template, &config.spec, &disk)?;
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::chown(
                &disk,
                Some(rustix::process::Uid::from_raw(65534)),
                Some(rustix::process::Gid::from_raw(65534)),
            )?;
            File::open(&disk)?.sync_all()?;
        }
    }
    if !disk.exists() {
        let staging_id = crate::domain::DiskStagingId::new();
        let staging = private.join(format!("private-{staging_id}.ext4.tmp"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&staging)?;
        rustix::fs::fallocate(
            &file,
            rustix::fs::FallocateFlags::empty(),
            0,
            u64::from(config.spec.resources.writable_mib) * 1024 * 1024,
        )?;
        file.sync_all()?;
        let owner = host::process_identity(std::process::id())?;
        // Preserve the exact executable inode even during a developer rebuild.
        let mut command = Command::new("/proc/self/exe");
        command
            .args(["internal", "format-private-disk"])
            .arg("--state-dir")
            .arg(state)
            .arg("--attempt")
            .arg(config.attempt.to_string())
            .arg("--instance")
            .arg(config.instance.to_string())
            .arg("--staging")
            .arg(staging_id.to_string())
            .arg("--owner-pid")
            .arg(owner.pid.to_string())
            .arg("--owner-start-ticks")
            .arg(owner.start_ticks.to_string());
        claims.format(state, &mut command)?;
        rustix::fs::fallocate(
            &file,
            rustix::fs::FallocateFlags::empty(),
            0,
            u64::from(config.spec.resources.writable_mib) * 1024 * 1024,
        )?;
        if file.metadata()?.blocks().saturating_mul(512)
            < u64::from(config.spec.resources.writable_mib) * 1024 * 1024
        {
            return Err(io::Error::other(
                "private backing did not retain its full physical allocation",
            ));
        }
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::chown(
                &staging,
                Some(rustix::process::Uid::from_raw(65534)),
                Some(rustix::process::Gid::from_raw(65534)),
            )?;
        }
        fs::set_permissions(&staging, fs::Permissions::from_mode(0o600))?;
        File::open(&staging)?.sync_all()?;
        fs::rename(&staging, &disk)?;
        File::open(&private)?.sync_all()?;
    }
    if !root.join("private.ext4").exists() {
        fs::hard_link(&disk, root.join("private.ext4"))?;
    }
    let path = |name: &str| {
        if config.mode == RuntimeMode::Jailed {
            format!("/{name}")
        } else {
            // Relative device paths let snapshots open the matching files in a
            // fresh attempt directory instead of reopening the source's disks.
            name.to_owned()
        }
    };
    let extra = if matches!(config.purpose, Purpose::Files { .. }) {
        " cell.management=files"
    } else if config.spec.egress != crate::egress::EgressPolicy::None {
        " cell.egress=public"
    } else {
        ""
    };
    let private_boot = if config.private_context.is_some() {
        " cell.network=private"
    } else {
        ""
    };
    let tcp_boot = if tcp_ports.is_empty() {
        String::new()
    } else {
        format!(
            " cell.tcp={}",
            tcp_ports
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        )
    };
    let mut json = serde_json::json!({
        "boot-source": {"kernel_image_path": path("vmlinux"), "boot_args": format!("console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init cell.attempt={}{tcp_boot}{extra}{private_boot}{}", config.attempt, if config.template.is_some() && !config.require_existing_disk { " cell.template=fresh" } else { "" })},
        "machine-config": {"vcpu_count": config.spec.resources.vcpus, "mem_size_mib": config.spec.resources.memory_mib},
        "drives": [
            {"drive_id":"runtime","path_on_host":path("runtime.ext4"),"is_root_device":true,"is_read_only":true},
            {"drive_id":"application","path_on_host":path("application.ext4"),"is_root_device":false,"is_read_only":true},
            {"drive_id":"private","path_on_host":path("private.ext4"),"is_root_device":false,"is_read_only":false,"cache_type":"Writeback"}
        ],
        "vsock":{"guest_cid":3,"uds_path":path("vsock.sock")}
    });
    if config.spec.egress != crate::egress::EgressPolicy::None || config.private_context.is_some() {
        json["network-interfaces"] = serde_json::json!([{"iface_id":"eth0","host_dev_name":"guest0","guest_mac":"02:fc:00:00:00:02"}]);
    }
    for (index, mount) in config.spec.mounts.iter().enumerate() {
        let name = format!("volume-{index}.ext4");
        let backing = crate::volume_jobs::directory(state, mount.volume).join("data.ext4");
        if !fs::symlink_metadata(&backing)?.is_file() {
            return Err(io::Error::other("volume backing is not a regular file"));
        }
        fs::hard_link(&backing, root.join(&name))?;
        json["drives"].as_array_mut().ok_or_else(|| io::Error::other("missing VM drives"))?.push(serde_json::json!({
            "drive_id":format!("volume-{index}"),"path_on_host":path(&name),"is_root_device":false,"is_read_only":mount.read_only,"cache_type":"Writeback"
        }));
    }
    host::atomic_json(&root.join("config.json"), &json)?;
    fs::set_permissions(root.join("config.json"), fs::Permissions::from_mode(0o444))?;
    Ok(())
}

pub(super) fn configure_volumes(socket: &Path, config: &SupervisorConfig) -> io::Result<()> {
    if config.spec.mounts.is_empty() {
        return Ok(());
    }
    if !matches!(
        host::guest_request(
            socket,
            config.attempt,
            "volume-capabilities",
            GuestAction::Capabilities
        ),
        Ok(GuestResult::Capabilities {
            volume_mount_version: Some(cell_protocol::volume::VERSION),
            ..
        })
    ) {
        return Err(io::Error::other(
            "guest runtime does not support local volume mounting",
        ));
    }
    let mounts = config
        .spec
        .mounts
        .iter()
        .enumerate()
        .map(|(index, mount)| {
            Ok(cell_protocol::volume::Mount {
                device: u8::try_from(index).map_err(io::Error::other)?,
                target: mount.target.clone(),
                read_only: mount.read_only,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    match host::guest_request(
        socket,
        config.attempt,
        "volume-mounts",
        GuestAction::MountVolumes { mounts },
    )? {
        GuestResult::State {
            state: GuestState::Ready,
        } => Ok(()),
        GuestResult::Error { message } => Err(io::Error::other(message)),
        _ => Err(io::Error::other(
            "unexpected guest volume mount acknowledgement",
        )),
    }
}
