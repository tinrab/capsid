use std::net::SocketAddr;

use capsid_error::{Error, Result};
use capsid_model::cluster_file::HostRole;
use serde::{Deserialize, Serialize};

use crate::{
    install::layout::{
        CONTROLLER_UNIT, CURRENT_BIN, CURRENT_CAPSID, CURRENT_GUEST_ASSETS, SEAL_FILE, SYSTEM_PATH,
        WORKER_STATE, WORKER_UNIT,
    },
    mcp::shell,
};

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
    pub(crate) listen: SocketAddr,

    pub(crate) acme: bool,
}

// What a host runs, which its unit's command line says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Setup {
    pub(crate) role: HostRole,

    // A controller that also runs instances.
    pub(crate) worker: bool,

    // A controller that opens its keyring with the key in the seal file.
    pub(crate) seal_file: bool,

    pub(crate) api_listen: Option<SocketAddr>,

    pub(crate) ssh_listen: Option<SocketAddr>,

    // Where other hosts reach a worker's ingress.
    pub(crate) ingress: Option<SocketAddr>,

    pub(crate) edge: Option<Edge>,

    // Flags for the daemon that pass through unchanged.
    pub(crate) args: Vec<String>,
}

impl Setup {
    // A unit is one line per setting, so nothing it holds may break a line.
    pub(crate) fn validate(&self) -> Result<()> {
        let misplaced = match self.role {
            HostRole::Controller => self.ingress.is_some(),
            HostRole::Worker => {
                self.api_listen.is_some()
                    || self.ssh_listen.is_some()
                    || !self.worker
                    || !self.seal_file
            }
        };
        if misplaced {
            return Err(Error::invalid(
                "--ingress-endpoint is for workers; --api-listen, --ssh-listen, --no-worker, and --no-seal-file are for controllers",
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

        if let Some(flag) = self.args.iter().find(|arg| self.writes(arg)) {
            return Err(Error::invalid(format!(
                "{flag} is a flag that install writes itself; leave it out of the daemon's flags"
            )));
        }
        Ok(())
    }

    // Every flag that install writes, with its values on this host. One that
    // takes no value has the empty one, and one that isn't set has none.
    fn flags(&self) -> [(&'static str, Vec<String>); 10] {
        let controller = self.role == HostRole::Controller;
        let when = |on: bool, value: &str| {
            if on {
                vec![value.to_owned()]
            } else {
                Vec::new()
            }
        };
        let address = |listen: Option<SocketAddr>| listen.iter().map(ToString::to_string).collect();
        let edge = self.edge.as_ref();
        [
            ("--state-dir", when(!controller, WORKER_STATE)),
            ("--guest-assets", when(true, CURRENT_GUEST_ASSETS)),
            ("--seal-file", when(controller && self.seal_file, SEAL_FILE)),
            ("--api-listen", address(self.api_listen)),
            ("--ssh-listen", address(self.ssh_listen)),
            ("--ingress-endpoint", address(self.ingress)),
            ("--edge", address(edge.map(|edge| edge.listen))),
            ("--edge-acme", when(edge.is_some_and(|edge| edge.acme), "")),
            ("--no-worker", when(controller && !self.worker, "")),
            // The daemon serves its default socket, where `cluster up` and
            // the CLI look for it.
            ("--socket", Vec::new()),
        ]
    }

    // Whether an argument sets a flag that install writes, alone or as
    // `--flag=value`.
    fn writes(&self, argument: &str) -> bool {
        let given = argument.split_once('=').map_or(argument, |(flag, _)| flag);
        self.flags().iter().any(|(flag, _)| *flag == given)
    }

    // The command that sets another host up like this.
    pub(crate) fn install_line(&self) -> String {
        let mut words = vec!["capsid".to_owned(), "install".to_owned()];
        for (flag, address) in [
            ("--api-listen", self.api_listen),
            ("--ssh-listen", self.ssh_listen),
            ("--ingress-endpoint", self.ingress),
            ("--edge", self.edge.as_ref().map(|edge| edge.listen)),
        ] {
            if let Some(address) = address {
                words.extend([flag.to_owned(), address.to_string()]);
            }
        }

        for (flag, on) in [
            (
                "--edge-acme",
                self.edge.as_ref().is_some_and(|edge| edge.acme),
            ),
            ("--no-worker", !self.worker),
            ("--no-seal-file", !self.seal_file),
        ] {
            if on {
                words.push(flag.to_owned());
            }
        }

        if !self.args.is_empty() {
            words.push("--".to_owned());
            words.extend(self.args.iter().map(|word| shell::quote(word).into_owned()));
        }
        words.join(" ")
    }

    // The command line of the unit, after the program.
    pub(crate) fn command(&self) -> Vec<String> {
        let mut command = vec![match self.role {
            HostRole::Controller => "daemon".to_owned(),
            HostRole::Worker => "worker".to_owned(),
        }];
        for (flag, values) in self.flags() {
            for value in values {
                command.push(flag.to_owned());
                if !value.is_empty() {
                    command.push(value);
                }
            }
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
        format!(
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
        )
    }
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
