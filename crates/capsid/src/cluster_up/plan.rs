use capsid_core::named_enum;
use capsid_error::{Error, Result};
use capsid_model::{
    cluster_file::{ClusterFile, Host, HostRole},
    release::{RELEASE_FILE, Release},
};
use capsid_protocol::ContentDigest;
use serde::Serialize;

use crate::{
    cluster_up::probe::Probe,
    install::{
        packages::NO_ISOLATION,
        release::refusal,
        unit::{Edge, Setup},
    },
    output::Table,
    version::{self, VERSION},
};

named_enum! {
    // What `capsid cluster up` does to one host.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
    pub(crate) enum Action {
        CopyRelease = "copy_release",
        // Stops with the rest of the cluster, and starts on this program's
        // release.
        Upgrade = "upgrade",
        StartCluster = "start_cluster",
        Join = "join",
        // Writes the unit and starts it, or restarts it where one runs.
        Install = "install",
        Restart = "restart",
        Start = "start",
        // Sets the labels and taints that the leader keeps of it.
        Mark = "mark",
    }
}

impl Action {
    fn phrase(self) -> &'static str {
        match self {
            Self::CopyRelease => "copy the release",
            Self::Upgrade => "upgrade",
            Self::StartCluster => "start the cluster",
            Self::Join => "join the cluster",
            Self::Install => "install",
            Self::Restart => "change the service and restart it",
            Self::Start => "start",
            Self::Mark => "set its labels and taints",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct HostPlan {
    pub(crate) name: String,

    pub(crate) role: HostRole,

    pub(crate) actions: Vec<Action>,

    #[serde(skip)]
    pub(crate) setup: Setup,
}

impl HostPlan {
    pub(crate) fn does(&self, action: Action) -> bool {
        self.actions.contains(&action)
    }

    // Whether `capsid install` has work on the host.
    pub(crate) fn installs(&self) -> bool {
        self.does(Action::Install) || self.does(Action::Restart)
    }
}

// What a host runs by the cluster file.
pub(crate) fn setup(file: &ClusterFile, host: &Host) -> Result<Setup> {
    let controller = host.role == HostRole::Controller;
    let setup = Setup {
        role: host.role,
        worker: host.worker,
        seal_file: !controller || file.seal_file,
        api_listen: controller.then(|| host.api_endpoint()),
        ssh_listen: host.ssh_listen,
        ingress: (!controller).then(|| host.ingress_endpoint()),
        edge: host.edge_listen().map(|listen| Edge {
            listen,
            acme: file.acme.is_some(),
        }),
        args: host.args.clone(),
    };
    setup
        .validate()
        .map_err(|error| Error::invalid(format!("host {}", host.name)).with_source(error))?;
    Ok(setup)
}

// The actions that bring the hosts to what the file says, in the file's order.
// `probes` has one for each host of the file, in the same order.
pub(crate) fn plan(file: &ClusterFile, probes: &[Probe], upgrade: bool) -> Result<Vec<HostPlan>> {
    let exists = check(file, probes, upgrade)?;
    let mut first = !exists;
    file.hosts
        .iter()
        .zip(probes)
        .map(|(host, probe)| {
            let setup = setup(file, host)?;
            let mut actions = Vec::new();
            if !probe.has_release {
                actions.push(Action::CopyRelease);
            }

            let digest = ContentDigest::of(setup.unit().as_bytes());
            let current = probe.current.is_some()
                && probe.unit_digest.as_deref() == Some(digest.hex())
                && probe
                    .record
                    .as_ref()
                    .is_some_and(|record| record.setup == setup);
            if probe.runs_another_release() {
                actions.push(Action::Upgrade);
            } else if probe.joined.is_none() {
                actions.push(Action::Install);
                let starts = first && host.role == HostRole::Controller;
                if starts {
                    first = false;
                }

                actions.push(if starts {
                    Action::StartCluster
                } else {
                    Action::Join
                });
            } else if !current {
                actions.push(if probe.active {
                    Action::Restart
                } else {
                    Action::Install
                });
            } else if !probe.active {
                actions.push(Action::Start);
            }
            Ok(HostPlan {
                name: host.name.to_string(),
                role: host.role,
                actions,
                setup,
            })
        })
        .collect()
}

// Refuses hosts that this file can't be applied to, naming all of them, and
// tells whether the cluster exists already.
fn check(file: &ClusterFile, probes: &[Probe], upgrade: bool) -> Result<bool> {
    let cluster = file
        .hosts
        .iter()
        .zip(probes)
        .find(|(host, probe)| host.role == HostRole::Controller && is_member(host, probe))
        .map(|(host, probe)| (&host.name, probe.cluster));
    let exists = cluster.is_some();
    let starter = file.controllers().next().map(|host| &host.name);
    let mut problems = Vec::new();
    for (host, probe) in file.hosts.iter().zip(probes) {
        let mut problem = |what: String| problems.push(format!("{}: {what}", host.name));
        if host.worker && probe.lacks_isolation {
            problem(format!("it {NO_ISOLATION}"));
        }

        for lacks in &probe.problems {
            problem(lacks.clone());
        }

        if let Some(why) = keeps_release(probe, upgrade) {
            problem(why);
        }

        let role = probe
            .joined
            .or_else(|| probe.record.as_ref().map(|record| record.setup.role));
        if let Some(role) = role.filter(|role| *role != host.role) {
            problem(format!(
                "it has another role now, {role}; put that back in the file, take the host out with `capsid cluster down FILE --host {} --yes`, and then add it as a {}",
                host.name, host.role
            ));
        } else if probe.has_controller_state
            && probe.joined.is_none()
            && !probe.replaced
            && (exists || Some(&host.name) != starter)
        {
            problem(
                "it already runs a Capsid of its own, which can't join a cluster; remove that with `capsid uninstall --purge --yes` there"
                    .to_owned(),
            );
        } else if probe.joined.is_some() || probe.replaced {
            match cluster {
                None => problem(
                    "it belongs to a cluster that none of the file's controllers is in".to_owned(),
                ),
                Some(_) if probe.cluster.is_none() => {
                    problem("it doesn't say which cluster it belongs to".to_owned());
                }
                Some((controller, cluster)) if probe.cluster != cluster => {
                    problem(format!("it belongs to another cluster than {controller}"));
                }
                Some(_) => {}
            }
        }
    }

    if !problems.is_empty() {
        return Err(Error::precondition_failed(format!(
            "nothing was changed:\n  {}",
            problems.join("\n  ")
        )));
    }
    Ok(exists)
}

// Why the host's release can't be replaced, if it is another one.
fn keeps_release(probe: &Probe, upgrade: bool) -> Option<String> {
    let current = probe
        .current
        .as_ref()
        .filter(|_| probe.runs_another_release())?;
    if probe.joined.is_none() {
        return Some(format!(
            "it has Capsid {current} and isn't in the cluster; upgrade it there first with `capsid install --upgrade`, from the release {VERSION}"
        ));
    }

    let Some(installed) = &probe.installed else {
        return Some(format!("its Capsid {current} has no {RELEASE_FILE}"));
    };
    let changes = installed.formats.changes(&version::formats());
    if !changes.is_empty() {
        return Some(refusal(installed, VERSION, &changes));
    }

    (!upgrade)
        .then(|| format!("it runs Capsid {current}; --upgrade moves the cluster to {VERSION}"))
}

fn is_member(host: &Host, probe: &Probe) -> bool {
    probe.joined == Some(host.role)
}

pub(crate) fn table(hosts: &[HostPlan]) -> Table {
    let mut table = Table::new("HOST\tROLE\tACTIONS");
    for host in hosts {
        let actions: Vec<&str> = host.actions.iter().map(|action| action.phrase()).collect();
        let actions = if actions.is_empty() {
            "none".to_owned()
        } else {
            actions.join(", ")
        };
        table.row(format_args!("{}\t{}\t{actions}", host.name, host.role));
    }
    table
}

// A release archive for the hosts must be the one this program belongs to.
pub(crate) fn check_release(release: &Release) -> Result<()> {
    if release.version != VERSION {
        return Err(Error::invalid(format!(
            "the release is {}, and this program is {VERSION}; use the two of one version",
            release.version
        )));
    }
    Ok(())
}
