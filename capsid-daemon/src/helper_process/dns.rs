use std::{os::unix::process::CommandExt, process::Command};

use capsid_core::units::mib;
use capsid_error::Result;
use capsid_host::{StateRoot, limit_resources};
use capsid_model::AttemptId;
use capsid_network::{Budget, owned_lease};
use capsid_protocol::network;
use rustix::process::Resource;

pub(crate) fn run_dns(root: &StateRoot, attempt: AttemptId) -> Result<()> {
    let lease = owned_lease(root, attempt)?;
    // Debug mode processes TCP synchronously and lets a stalled client block UDP.
    // PID 1 death kills every TCP worker; --kill-child ties it to our owner.
    let budget = Budget::load()?;
    limit_resources(&[
        (Resource::As, mib(u64::from(budget.dns_address_space_mib))),
        (Resource::Nofile, u64::from(budget.dns_descriptors)),
        (Resource::Core, 0),
    ])?;
    let mut command = Command::new("unshare");
    command
        .args([
            "--pid",
            "--fork",
            "--kill-child=SIGKILL",
            "--",
            "dnsmasq",
            "--keep-in-foreground",
            "--pid-file=",
            // Keep the helper's execution identity, including rootless nodes
            // with only one mapped UID. Never consult ambient user/group names.
            "--user=",
            "--group=",
            "--conf-file=/dev/null",
            "--no-hosts",
            "--no-resolv",
            "--no-poll",
            "--no-ident",
            "--bind-interfaces",
            "--cache-size=256",
            "--dns-forward-max=16",
            "--edns-packet-max=1232",
            "--fast-dns-retry=1000,3000",
            "--log-facility=-",
        ])
        .arg(format!("--listen-address={}", network::HOST_ADDRESS))
        .arg(format!("--max-tcp-connections={}", budget.dns_tcp_workers));
    if lease.uplink.public() {
        command.arg(format!("--server={}#53", lease.options.dns_upstream));
    } else {
        command.arg("--local=/#/");
    }

    if let Some(context) = &lease.private_context {
        for service in &context.network.services {
            command.arg(format!("--local=/{}/", service.name));
            if context
                .attachment
                .allow
                .iter()
                .any(|permission| permission.service == service.name)
            {
                command.arg(format!(
                    "--host-record={},{}",
                    service.name, service.address
                ));
                // Service names are labels, so `ORDINAL.SERVICE` and
                // `holder.SERVICE` name no other service.
                for (ordinal, address) in service.ordinals.iter().enumerate() {
                    command.arg(format!(
                        "--host-record={ordinal}.{},{address}",
                        service.name
                    ));
                }

                if let Some(holder) = &service.holder {
                    command.arg(format!(
                        "--host-record=holder.{},{}",
                        service.name, holder.address
                    ));
                }

                // `_SERVICE._tcp.SERVICE` lists each allowed port, at the
                // service name or at each ordinal name.
                let name = &service.name;
                for binding in context
                    .attachment
                    .allow
                    .iter()
                    .filter(|binding| binding.service == *name)
                {
                    let port = binding.port;
                    if service.ordinals.is_empty() {
                        command.arg(format!("--srv-host=_{name}._tcp.{name},{name},{port}"));
                    }

                    for ordinal in 0..service.ordinals.len() {
                        command.arg(format!(
                            "--srv-host=_{name}._tcp.{name},{ordinal}.{name},{port}"
                        ));
                    }
                }
            }
        }
    }
    Err(command.exec().into())
}
