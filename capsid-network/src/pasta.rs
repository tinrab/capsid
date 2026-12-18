use std::{convert::Infallible, io, os::unix::process::CommandExt, process::Command};

use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::AttemptId;

use crate::{
    command::{self, Namespace, Route},
    lease::LeaseRecord,
    preflight::PASTA,
    uplink::GUEST_LINK,
};

// Runs in the uplink helper, which the supervisor started in the node's
// namespaces: once the attempt's exist, it becomes the `pasta` that connects
// them to the node's network. Published ports reach guests over vsock, so it
// forwards none; `--no-map-gw` keeps the node's own services out of reach.
pub fn run_uplink(root: &StateRoot, attempt: AttemptId) -> Result<Infallible> {
    if !capsid_host::receive_start_token(&mut io::stdin())? {
        return Err(Error::internal("network uplink received no start token"));
    }

    let lease = LeaseRecord::read(&root.attempt(attempt))?
        .ok_or_else(|| Error::not_found("network lease is missing"))?;
    if lease.attempt != attempt || !capsid_host::bind_to_owner(&lease.supervisor)? {
        return Err(Error::conflict("network uplink lost its supervisor"));
    }

    let namespaces = format!("/proc/{}/ns", lease.supervisor.pid);
    let error = Command::new(PASTA).args(arguments(&namespaces)).exec();
    Err(error.into())
}

fn arguments(namespaces: &str) -> Vec<String> {
    [
        "--foreground",
        "--quiet",
        "--ipv4-only",
        "--config-net",
        "--no-map-gw",
        "--ns-ifname",
        GUEST_LINK,
        "--tcp-ports",
        "none",
        "--udp-ports",
        "none",
        "--tcp-ns",
        "none",
        "--udp-ns",
        "none",
    ]
    .into_iter()
    .map(str::to_owned)
    .chain([
        "--userns".to_owned(),
        format!("{namespaces}/user"),
        "--netns".to_owned(),
        format!("{namespaces}/net"),
    ])
    .collect()
}

// Whether `pasta` has configured the uplink, which ends with its default
// route.
pub(crate) fn ready() -> Result<bool> {
    let routes: Vec<Route> =
        command::ip_json(Namespace::Current, &["-4", "route", "show", "default"])?;
    Ok(routes
        .iter()
        .any(|route| route.dev.as_deref() == Some(GUEST_LINK)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_the_uplink_joins_the_attempts_namespaces_and_forwards_no_ports() {
        let arguments = arguments("/proc/42/ns");
        assert!(arguments.ends_with(&[
            "--userns".to_owned(),
            "/proc/42/ns/user".to_owned(),
            "--netns".to_owned(),
            "/proc/42/ns/net".to_owned(),
        ]));
        for flag in ["--tcp-ports", "--udp-ports", "--tcp-ns", "--udp-ns"] {
            let position = arguments.iter().position(|argument| argument == flag);
            assert_eq!(
                position.map(|position| arguments[position + 1].as_str()),
                Some("none"),
                "{flag}"
            );
        }
        assert!(arguments.contains(&"--no-map-gw".to_owned()));
    }
}
