use std::{path::Path, str};

use capsid_authority::replaced_path;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    ClusterId,
    cluster_file::HostRole,
    release::{ARCHITECTURE, OtherRelease, RELEASE, RELEASE_FILE},
};

use crate::{
    cluster_up::host::{Remote, printable},
    install::{
        layout::{
            CONTROLLER_STATE, CONTROLLER_UNIT, CURRENT, HOST_RECORD, RELEASES, SYSTEM_PATH, UNITS,
            WORKER_UNIT,
        },
        packages::{KVM, OS_RELEASE, RUNSC, SYSTEMD, TOOLS, debian_like},
        record::HostRecord,
        request::membership,
    },
};

// Ends the lines of the probe; the host's record follows it.
const RECORD: &str = "record";

// Ends the host's record; the `release.json` of its current release follows.
const CURRENT_RELEASE: &str = "current-release";

// What a host answered before anything on it changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Probe {
    // What the host lacks for Capsid, in the operator's words.
    pub(crate) problems: Vec<String>,

    // It has neither KVM nor gVisor, one of which a worker needs.
    pub(crate) lacks_isolation: bool,

    // The version `/opt/capsid/current` points at.
    pub(crate) current: Option<String>,

    // Whether this program's release is on the host.
    pub(crate) has_release: bool,

    // The host's membership in a cluster, by what it is there.
    pub(crate) joined: Option<HostRole>,

    // It ran a controller that a restored or rebuilt cluster took the place of,
    // so it joins again.
    pub(crate) replaced: bool,

    // That cluster.
    pub(crate) cluster: Option<ClusterId>,

    // A controller's state is there, in a cluster or alone.
    pub(crate) has_controller_state: bool,

    pub(crate) active: bool,

    pub(crate) unit_digest: Option<String>,

    pub(crate) record: Option<HostRecord>,

    // The version and formats of the current release.
    pub(crate) installed: Option<OtherRelease>,
}

impl Probe {
    pub(crate) fn runs_another_release(&self) -> bool {
        self.current
            .as_ref()
            .is_some_and(|current| current != RELEASE)
    }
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

// Prints the ID of the cluster that a membership file names first. The file
// also holds keys, which stay on the host.
pub(crate) fn print_cluster(membership: &Path) -> String {
    format!(
        "echo cluster=$(grep -o '\"id\": *\"[0-9a-f-]*\"' {} | head -n 1 | cut -d '\"' -f 4)",
        membership.display()
    )
}

// Prints `key=value` lines and then the host's record; it changes nothing.
// Everything in it is a constant of this program.
fn script() -> String {
    let tools: Vec<&str> = TOOLS.iter().map(|(tool, _)| *tool).collect();
    let controller = membership(HostRole::Controller);
    let worker = membership(HostRole::Worker);
    let database = StateRoot::new(CONTROLLER_STATE).controller_db();
    format!(
        "PATH={SYSTEM_PATH}
echo arch=$(uname -m)
[ -d {SYSTEMD} ] && echo systemd=
(: <> {KVM}) 2>/dev/null && echo isolation=
command -v {RUNSC} >/dev/null && echo isolation=
sed -n 's/^ID\\(_LIKE\\)\\{{0,1\\}}=/os=ID=/p' {OS_RELEASE}
for tool in {tools}; do command -v $tool >/dev/null || echo missing=$tool; done
[ -L {CURRENT} ] && echo current=$(basename \"$(readlink {CURRENT})\")
[ -d {RELEASES}/{RELEASE} ] && echo release=
[ -e {controller} ] && echo joined=controller && {controller_cluster}
[ -e {worker} ] && echo joined=worker && {worker_cluster}
[ -e {database} ] && echo state=
[ -e {replaced} ] && echo replaced=
for unit in {CONTROLLER_UNIT} {WORKER_UNIT}; do
  systemctl is-active --quiet $unit && echo active=
  [ -e {UNITS}/$unit ] && echo unit=$(sha256sum < {UNITS}/$unit)
done
echo {RECORD}
[ -e {HOST_RECORD} ] && cat {HOST_RECORD}
echo
echo {CURRENT_RELEASE}
[ ! -e {CURRENT}/{RELEASE_FILE} ] || cat {CURRENT}/{RELEASE_FILE}
",
        tools = tools.join(" "),
        controller = controller.display(),
        worker = worker.display(),
        database = database.display(),
        replaced = replaced_path(&database).display(),
        controller_cluster = print_cluster(&controller),
        worker_cluster = print_cluster(&worker),
    )
}

pub(crate) fn parse(answer: &[u8]) -> Result<Probe> {
    let answer = str::from_utf8(answer)
        .map_err(|error| Error::invalid("the answer is not UTF-8").with_source(error))?;
    let cut = || Error::invalid("the answer was cut off");
    let (lines, rest) = answer
        .split_once(&format!("\n{RECORD}\n"))
        .ok_or_else(cut)?;
    let (record, installed) = rest
        .split_once(&format!("\n{CURRENT_RELEASE}\n"))
        .ok_or_else(cut)?;
    let mut probe = Probe {
        installed: match installed.trim() {
            "" => None,
            installed => Some(serde_json::from_str(installed)?),
        },
        lacks_isolation: true,
        ..Probe::default()
    };
    // The record of another release may be one this program can't read; the
    // formats of the two then differ, which is what the operator hears.
    let same = probe
        .installed
        .as_ref()
        .is_none_or(|installed| installed.version == RELEASE);
    if !record.trim().is_empty() {
        match HostRecord::parse(record.as_bytes()) {
            Ok(record) => probe.record = Some(record),
            Err(error) if same => return Err(error),
            Err(_) => {}
        }
    }

    let mut arch = "";
    let mut systemd = false;
    let mut debian = false;
    let mut missing = Vec::new();
    for line in lines.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key {
            "arch" => arch = value,
            "systemd" => systemd = true,
            "isolation" => probe.lacks_isolation = false,
            "os" => debian |= debian_like(value),
            "missing" => missing.push(value),
            "current" => probe.current = Some(printable(value.as_bytes())),
            "release" => probe.has_release = true,
            "joined" if value == "controller" => probe.joined = Some(HostRole::Controller),
            "joined" if value == "worker" => probe.joined = Some(HostRole::Worker),
            "cluster" => probe.cluster = value.parse().ok(),
            "state" => probe.has_controller_state = true,
            "replaced" => probe.replaced = true,
            "active" => probe.active = true,
            // `sha256sum` ends its line with the name of its input.
            "unit" => probe.unit_digest = value.split(' ').next().map(str::to_owned),
            _ => {}
        }
    }

    if probe.replaced {
        probe.joined = None;
    }

    let mut problem = |lacks: bool, what: String| {
        if lacks {
            probe.problems.push(what);
        }
    };
    problem(arch != ARCHITECTURE, "it isn't an x86-64 host".to_owned());
    problem(!systemd, "it doesn't run systemd".to_owned());
    problem(
        !debian && !missing.is_empty(),
        format!(
            "it lacks {}, which only Debian and Ubuntu get installed",
            printable(missing.join(", ").as_bytes())
        ),
    );
    Ok(probe)
}
