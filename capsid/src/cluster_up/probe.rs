use std::str;

use capsid_error::{Error, Result};
use capsid_model::{cluster_file::HostRole, release::ARCHITECTURE};

use crate::{
    cluster_up::host::{Remote, printable},
    install::{
        layout::{
            CONTROLLER_STATE, CONTROLLER_UNIT, CURRENT, HOST_RECORD, RELEASES, SYSTEM_PATH, UNITS,
            WORKER_UNIT,
        },
        packages::{KVM, OS_RELEASE, SYSTEMD, TOOLS, debian_like},
        record::HostRecord,
        request::membership,
    },
    version::VERSION,
};

// Ends the lines of the probe; the host's record follows it.
const RECORD: &str = "record";

// What a host answered before anything on it changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Probe {
    // What the host lacks for Capsid, in the operator's words.
    pub(crate) problems: Vec<String>,

    // The version `/opt/capsid/current` points at.
    pub(crate) current: Option<String>,

    // Whether this program's release is on the host.
    pub(crate) has_release: bool,

    // The host's membership in a cluster, by what it is there.
    pub(crate) joined: Option<HostRole>,

    // A controller's state is there, in a cluster or alone.
    pub(crate) has_controller_state: bool,

    pub(crate) active: bool,

    pub(crate) unit_digest: Option<String>,

    pub(crate) record: Option<HostRecord>,
}

pub(crate) async fn probe(remote: &Remote) -> Result<Probe> {
    parse(&remote.run(&["sh", "-c", &script()]).await?).map_err(|error| {
        Error::failure(
            error.category(),
            format!("{}: can't read the probe's answer", remote.name),
        )
        .with_source(error)
    })
}

// Prints `key=value` lines and then the host's record; it changes nothing.
// Everything in it is a constant of this program.
fn script() -> String {
    let tools: Vec<&str> = TOOLS.iter().map(|(tool, _)| *tool).collect();
    let controller = membership(HostRole::Controller);
    let worker = membership(HostRole::Worker);
    format!(
        "PATH={SYSTEM_PATH}
echo arch=$(uname -m)
[ -d {SYSTEMD} ] && echo systemd=
[ -e {KVM} ] && echo kvm=
sed -n 's/^ID\\(_LIKE\\)\\{{0,1\\}}=/os=ID=/p' {OS_RELEASE}
for tool in {tools}; do command -v $tool >/dev/null || echo missing=$tool; done
[ -L {CURRENT} ] && echo current=$(basename \"$(readlink {CURRENT})\")
[ -d {RELEASES}/{VERSION} ] && echo release=
[ -e {controller} ] && echo joined=controller
[ -e {worker} ] && echo joined=worker
[ -e {CONTROLLER_STATE}/controller.db ] && echo state=
for unit in {CONTROLLER_UNIT} {WORKER_UNIT}; do
  systemctl is-active --quiet $unit && echo active=
  [ -e {UNITS}/$unit ] && echo unit=$(sha256sum < {UNITS}/$unit)
done
echo {RECORD}
[ ! -e {HOST_RECORD} ] || cat {HOST_RECORD}
",
        tools = tools.join(" "),
        controller = controller.display(),
        worker = worker.display(),
    )
}

pub(crate) fn parse(answer: &[u8]) -> Result<Probe> {
    let answer = str::from_utf8(answer)
        .map_err(|error| Error::invalid("the answer is not UTF-8").with_source(error))?;
    let (lines, record) = answer
        .split_once(&format!("\n{RECORD}\n"))
        .ok_or_else(|| Error::invalid("the answer was cut off"))?;
    let mut probe = Probe {
        record: if record.trim().is_empty() {
            None
        } else {
            Some(HostRecord::parse(record.as_bytes())?)
        },
        ..Probe::default()
    };
    let mut arch = "";
    let mut systemd = false;
    let mut kvm = false;
    let mut debian = false;
    let mut missing = Vec::new();
    for line in lines.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key {
            "arch" => arch = value,
            "systemd" => systemd = true,
            "kvm" => kvm = true,
            "os" => debian |= debian_like(value),
            "missing" => missing.push(value),
            "current" => probe.current = Some(printable(value.as_bytes())),
            "release" => probe.has_release = true,
            "joined" if value == "controller" => probe.joined = Some(HostRole::Controller),
            "joined" if value == "worker" => probe.joined = Some(HostRole::Worker),
            "state" => probe.has_controller_state = true,
            "active" => probe.active = true,
            // `sha256sum` ends its line with the name of its input.
            "unit" => probe.unit_digest = value.split(' ').next().map(str::to_owned),
            _ => {}
        }
    }

    let mut problem = |lacks: bool, what: String| {
        if lacks {
            probe.problems.push(what);
        }
    };
    problem(arch != ARCHITECTURE, "it isn't an x86-64 host".to_owned());
    problem(!systemd, "it doesn't run systemd".to_owned());
    problem(
        !kvm,
        "it has no /dev/kvm; turn on virtualization, or nested virtualization for a VM".to_owned(),
    );
    problem(
        !debian && !missing.is_empty(),
        format!(
            "it lacks {}, which only Debian and Ubuntu get installed",
            printable(missing.join(", ").as_bytes())
        ),
    );
    Ok(probe)
}
