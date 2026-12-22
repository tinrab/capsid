use std::{fmt::Write as _, net::SocketAddr};

use capsid_error::{Error, Result};
use capsid_model::{cluster::Labels, cluster_file::HostRole};
use serde::{Deserialize, Serialize};

use crate::install::layout::{
    CONTROLLER_UNIT, CURRENT_BIN, CURRENT_CAPSID, CURRENT_GUEST_ASSETS, SEAL_FILE, SYSTEM_PATH,
    WORKER_STATE, WORKER_UNIT,
};

// The flags that `Setup::command` writes, which `args` can't repeat.
const WRITTEN_FLAGS: [&str; 12] = [
    "--state-dir",
    "--guest-assets",
    "--seal-file",
    "--api-listen",
    "--ssh-listen",
    "--ingress-endpoint",
    "--label",
    "--taint",
    "--edge",
    "--edge-acme",
    "--no-worker",
    "--socket",
];

pub(crate) fn unit_name(role: HostRole) -> &'static str {
    match role {
        HostRole::Controller => CONTROLLER_UNIT,
        HostRole::Worker => WORKER_UNIT,
    }
}

// An edge on this host: where it listens, and whether it serves the
// certificates the leader gets from the cluster's ACME CA.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Edge {
    pub listen: SocketAddr,

    pub acme: bool,
}

// What a host runs, which its unit's command line says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Setup {
    pub role: HostRole,

    // A controller that also runs instances.
    pub worker: bool,

    pub api_listen: Option<SocketAddr>,

    pub ssh_listen: Option<SocketAddr>,

    // Where other hosts reach a worker's ingress.
    pub ingress: Option<SocketAddr>,

    pub edge: Option<Edge>,

    pub labels: Labels,

    pub taints: Labels,

    // Flags the cluster file passes through unchanged.
    pub args: Vec<String>,
}

impl Setup {
    // A unit is one line per setting, so nothing it holds may break a line.
    pub(crate) fn validate(&self) -> Result<()> {
        let misplaced = match self.role {
            HostRole::Controller => self.ingress.is_some(),
            HostRole::Worker => {
                self.api_listen.is_some() || self.ssh_listen.is_some() || !self.worker
            }
        };
        if misplaced {
            return Err(Error::invalid(
                "--ingress-endpoint is for workers; --api-listen, --ssh-listen, and --no-worker are for controllers",
            ));
        }

        if let Some(word) = self
            .args
            .iter()
            .find(|word| word.chars().any(char::is_control))
        {
            return Err(Error::invalid(format!(
                "{word:?} holds a control character, which a unit can't"
            )));
        }

        if let Some(flag) = self.args.iter().find(|arg| written(arg)) {
            return Err(Error::invalid(format!(
                "{flag} is a flag that install writes itself; leave it out of the daemon's flags"
            )));
        }
        Ok(())
    }

    // The command line of the unit, after the program.
    pub(crate) fn command(&self) -> Vec<String> {
        let mut command = match self.role {
            HostRole::Controller => vec!["daemon".to_owned()],
            HostRole::Worker => vec![
                "worker".to_owned(),
                "--state-dir".to_owned(),
                WORKER_STATE.to_owned(),
            ],
        };
        command.extend(["--guest-assets".to_owned(), CURRENT_GUEST_ASSETS.to_owned()]);
        let mut flag = |name: &str, value: String| command.extend([name.to_owned(), value]);
        if self.role == HostRole::Controller {
            flag("--seal-file", SEAL_FILE.to_owned());
        }

        if let Some(address) = self.api_listen {
            flag("--api-listen", address.to_string());
        }

        if let Some(address) = self.ssh_listen {
            flag("--ssh-listen", address.to_string());
        }

        if let Some(address) = self.ingress {
            flag("--ingress-endpoint", address.to_string());
        }

        for (key, value) in self.labels.iter() {
            flag("--label", format!("{key}={value}"));
        }

        for (key, value) in self.taints.iter() {
            flag("--taint", format!("{key}={value}"));
        }

        if let Some(edge) = &self.edge {
            flag("--edge", edge.listen.to_string());
        }

        if self.edge.as_ref().is_some_and(|edge| edge.acme) {
            command.push("--edge-acme".to_owned());
        }

        if self.role == HostRole::Controller && !self.worker {
            command.push("--no-worker".to_owned());
        }

        command.extend(self.args.iter().cloned());
        command
    }

    pub(crate) fn unit(&self) -> String {
        let mut exec = quote(CURRENT_CAPSID);
        for argument in self.command() {
            exec.push(' ');
            exec.push_str(&quote(&argument));
        }

        let description = match self.role {
            HostRole::Controller => "Capsid",
            HostRole::Worker => "Capsid worker",
        };
        let mut unit = String::new();
        let _ = write!(
            unit,
            "# Written by capsid install; capsid cluster up rewrites it.\n\
             [Unit]\n\
             Description={description}\n\
             After=network-online.target\n\
             Wants=network-online.target\n\
             \n\
             [Service]\n\
             Environment=\"PATH={CURRENT_BIN}:{SYSTEM_PATH}\"\n\
             ExecStart={exec}\n\
             Restart=on-failure\n\
             RestartSec=5s\n\
             \n\
             [Install]\n\
             WantedBy=multi-user.target\n"
        );
        unit
    }
}

// Whether an argument sets a flag that `command` writes, alone or as
// `--flag=value`.
fn written(argument: &str) -> bool {
    let flag = argument.split_once('=').map_or(argument, |(flag, _)| flag);
    WRITTEN_FLAGS.contains(&flag)
}

// One argument of `ExecStart`, quoted so that systemd reads it back as it
// is: no specifier, variable, or word splitting.
fn quote(argument: &str) -> String {
    let mut quoted = String::with_capacity(argument.len() + 2);
    quoted.push('"');
    for character in argument.chars() {
        match character {
            '"' | '\\' => {
                quoted.push('\\');
                quoted.push(character);
            }
            '%' => quoted.push_str("%%"),
            '$' => quoted.push_str("$$"),
            character => quoted.push(character),
        }
    }

    quoted.push('"');
    quoted
}
