use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    num::NonZeroU16,
    path::Path,
};

use capsid_core::{named_enum, units::KIB};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Name, Result, Validate,
    certificate::AcmeSpec,
    cluster::{Endpoint, Labels, Marks},
    edge::validate_host,
    valid::parse_file,
};

pub const MAX_FILE_BYTES: u64 = 256 * KIB;

const MAX_HOSTS: usize = 256;

// How many controllers a cluster runs: an even number tolerates no more
// failures than the odd one below it.
const CONTROLLER_COUNTS: [usize; 3] = [1, 3, 5];

const CLUSTER_PORT: u16 = 7000;

const INGRESS_PORT: u16 = 7001;

const API_PORT: u16 = 7443;

const EDGE_LISTEN: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 443);

const LETS_ENCRYPT: &str = "https://acme-v02.api.letsencrypt.org/directory";

// The file `capsid cluster up` takes: the hosts of a cluster and what each
// one runs.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterFile {
    // Also the name of the operator's context.
    pub name: Name,

    // Whether the controllers open the keyring with the key in a seal file;
    // without one, key shares do.
    #[serde(default = "default_seal_file")]
    pub seal_file: bool,

    pub api: Option<Api>,

    pub acme: Option<Acme>,

    #[serde(rename = "host")]
    pub hosts: Vec<Host>,
}

// The route to the cluster's API at its edges.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Api {
    pub host: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Acme {
    pub email: String,

    // The operator agrees to the CA's terms of service, which nothing does
    // for them.
    pub agree_terms: bool,

    #[serde(default = "default_directory")]
    pub directory: String,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum HostRole {
        Controller = "controller",
        Worker = "worker",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Host {
    pub name: Name,

    // Where the operator's `ssh` reaches the host; `root@ADDRESS` without it.
    ssh: Option<String>,

    // Where the other hosts reach it.
    pub address: IpAddr,

    pub role: HostRole,

    // Whether a controller also runs instances.
    #[serde(default = "default_worker")]
    pub worker: bool,

    #[serde(default)]
    pub edge: bool,

    edge_listen: Option<SocketAddr>,

    cluster_port: Option<NonZeroU16>,

    ingress_port: Option<NonZeroU16>,

    api_port: Option<NonZeroU16>,

    // Where a controller serves SSH to sandboxes.
    pub ssh_listen: Option<SocketAddr>,

    #[serde(default)]
    labels: Labels,

    #[serde(default)]
    taints: Labels,

    // Flags for the daemon that the file has no field for.
    #[serde(default)]
    pub args: Vec<String>,
}

fn default_worker() -> bool {
    true
}

fn default_seal_file() -> bool {
    true
}

fn default_directory() -> String {
    LETS_ENCRYPT.to_owned()
}

impl Acme {
    pub fn spec(&self) -> AcmeSpec {
        AcmeSpec {
            directory: self.directory.clone(),
            contact: self.email.clone(),
            agree_terms: self.agree_terms,
            binding: None,
            roots: None,
        }
    }
}

impl Host {
    // The host as an `ssh://` URL.
    pub fn ssh(&self) -> String {
        match &self.ssh {
            Some(ssh) if ssh.starts_with("ssh://") => ssh.clone(),
            Some(ssh) => format!("ssh://{ssh}"),
            None => match self.address {
                IpAddr::V4(address) => format!("ssh://root@{address}"),
                IpAddr::V6(address) => format!("ssh://root@[{address}]"),
            },
        }
    }

    // Where the cluster's other members reach a controller.
    pub fn cluster_endpoint(&self) -> SocketAddr {
        self.at(self.cluster_port, CLUSTER_PORT)
    }

    pub fn ingress_endpoint(&self) -> SocketAddr {
        self.at(self.ingress_port, INGRESS_PORT)
    }

    pub fn api_endpoint(&self) -> SocketAddr {
        self.at(self.api_port, API_PORT)
    }

    pub fn edge_listen(&self) -> Option<SocketAddr> {
        self.edge.then(|| self.edge_listen.unwrap_or(EDGE_LISTEN))
    }

    pub fn marks(&self) -> Marks {
        Marks {
            labels: self.labels.clone(),
            taints: self.taints.clone(),
        }
    }

    fn at(&self, port: Option<NonZeroU16>, default: u16) -> SocketAddr {
        SocketAddr::new(self.address, port.map_or(default, NonZeroU16::get))
    }
}

impl Validate for Host {
    fn validate(&self) -> Result<()> {
        let unreachable = || {
            Error::invalid(
                "address is where the other hosts reach this one, in 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, or fc00::/7",
            )
        };
        if self.address.is_loopback() {
            return Err(unreachable());
        }

        Endpoint::try_from(SocketAddr::new(self.address, CLUSTER_PORT))
            .map_err(|error| unreachable().with_source(error))?;

        if self.role == HostRole::Worker && !self.worker {
            return Err(Error::invalid("worker = false is for controllers"));
        }

        let scheduled = self.edge || !self.marks().is_empty();
        if !self.worker && scheduled {
            return Err(Error::invalid(
                "a controller with worker = false has no edge, labels, or taints",
            ));
        }

        if self.edge_listen.is_some() && !self.edge {
            return Err(Error::invalid("edge_listen needs edge = true"));
        }

        if self.role == HostRole::Worker
            && (self.cluster_port.is_some() || self.api_port.is_some() || self.ssh_listen.is_some())
        {
            return Err(Error::invalid(
                "cluster_port, api_port, and ssh_listen are for controllers",
            ));
        }

        if self.role == HostRole::Controller && self.ingress_port.is_some() {
            return Err(Error::invalid("ingress_port is for workers"));
        }
        Ok(())
    }
}

impl ClusterFile {
    pub fn parse(path: &Path, text: &str) -> Result<Self> {
        parse_file(path, text)
    }

    pub fn controllers(&self) -> impl Iterator<Item = &Host> {
        self.hosts
            .iter()
            .filter(|host| host.role == HostRole::Controller)
    }
}

impl Validate for ClusterFile {
    fn validate(&self) -> Result<()> {
        if self.hosts.len() > MAX_HOSTS {
            return Err(Error::invalid(format!(
                "a cluster file names at most {MAX_HOSTS} hosts"
            )));
        }

        if !CONTROLLER_COUNTS.contains(&self.controllers().count()) {
            return Err(Error::invalid("a cluster has 1, 3, or 5 controllers"));
        }

        let mut names = BTreeSet::new();
        let mut addresses = BTreeSet::new();
        let mut destinations = BTreeSet::new();
        for host in &self.hosts {
            host.validate().map_err(|error| {
                Error::invalid(format!("invalid host {}", host.name)).with_source(error)
            })?;
            if !names.insert(host.name.as_str())
                || !addresses.insert(host.address)
                || !destinations.insert(host.ssh())
            {
                return Err(Error::invalid(format!(
                    "host {} has the name, address, or ssh of another host",
                    host.name
                )));
            }
        }

        let edges = self.hosts.iter().any(|host| host.edge);
        if (self.api.is_some() || self.acme.is_some()) && !edges {
            return Err(Error::invalid(
                "[api] and [acme] need a host with edge = true",
            ));
        }

        if let Some(api) = &self.api {
            validate_host(&api.host)?;
        }

        if let Some(acme) = &self.acme {
            acme.spec().validate()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
