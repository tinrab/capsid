use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

use capsid_client::Client;
use capsid_core::named_enum;
use capsid_egress::access::{Entry, PutRequest, RemoveRequest};
use capsid_error::{Error, Result};
use capsid_model::{
    Egress, EgressSelector, Name, PolicyReference, Validate as _,
    api::route,
    change::{EgressChange, EgressEdit},
    egress::{Allowed, AllowedHost, SecretHost, Status},
    time::UnixMillis,
};
use capsid_protocol::read_bounded;
use clap::{Args, Subcommand};
use serde::Serialize;

use crate::{
    cli::{RequestArgs, TargetArgs},
    definition::MAX_DEFINITION_BYTES,
    output::{Output, Table, elapsed, or_dash},
};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub(crate) enum Network {
        // No network card.
        None = "none",
        // A network that leads nowhere until somebody opens it.
        Closed = "closed",
        Public = "public",
    }
}

impl From<Network> for Egress {
    fn from(network: Network) -> Self {
        match network {
            Network::None => Self::None,
            Network::Closed => Self::Closed,
            Network::Public => Self::Public,
        }
    }
}

// Where what a command starts may connect. A command that isn't cut off by
// default says so in its own help of `--egress`.
#[derive(Clone, Default, Args)]
pub(crate) struct EgressArgs {
    #[arg(
        long,
        value_name = "none|closed|public",
        help = "Where it may connect: `none`, which is the default, `closed`, which `capsid set` can open later, or `public`"
    )]
    egress: Option<Network>,

    #[arg(
        long,
        conflicts_with = "egress",
        value_name = "NAME",
        help = "The egress policy it follows"
    )]
    egress_policy: Option<Name>,

    #[arg(
        long = "allow-host",
        value_name = "HOST[:PORT]",
        conflicts_with_all = ["egress", "egress_policy"],
        help = "A host it may reach, at port 443 unless you name one; `*.example.com` is every host below example.com; repeat for several"
    )]
    allowed_hosts: Vec<AllowedHost>,

    #[arg(
        long = "secret-host",
        value_name = "[ENV=]SECRET@HOST[:PORT][:FORM]",
        conflicts_with = "egress_policy",
        help = "A host at which Capsid adds the secret to each request, so that nothing in the sandbox has it: as a bearer token, with `basic` or `basic/USER` as a password, or as the value of the header that FORM names; ENV gets a placeholder, for programs that don't start without one; repeat for several. It may reach nothing else, except with --allow-host or `--egress public`"
    )]
    secret_hosts: Vec<SecretHost>,
}

impl EgressArgs {
    pub(crate) fn is_given(&self) -> bool {
        self.egress.is_some()
            || self.egress_policy.is_some()
            || !self.allowed_hosts.is_empty()
            || !self.secret_hosts.is_empty()
    }

    pub(crate) fn has_network(&self) -> bool {
        self.is_given() && !matches!(self.egress, Some(Network::None | Network::Closed))
    }

    pub(crate) fn secret_hosts(&self) -> BTreeSet<&str> {
        self.secret_hosts
            .iter()
            .map(|at| at.host.as_str())
            .collect()
    }

    // Where it connects, in words for a model.
    pub(crate) fn reach(&self) -> String {
        if self.egress_policy.is_some() {
            return "Sandboxes reach only the hosts that a policy allows, and the names of others \
                    don't resolve"
                .to_owned();
        }

        if !self.has_network() {
            return "Sandboxes have no network".to_owned();
        }

        if self.egress == Some(Network::Public) {
            return "Sandboxes reach the public internet".to_owned();
        }

        let secrets = self.secret_hosts.iter().map(|at| at.host.to_string());
        let hosts = self.allowed_hosts.iter().map(ToString::to_string);
        let hosts: BTreeSet<_> = hosts.chain(secrets).collect();
        format!(
            "Sandboxes reach only these hosts, and the names of others don't resolve: {}",
            hosts.into_iter().collect::<Vec<_>>().join(", ")
        )
    }

    pub(crate) fn without_secrets(self) -> Self {
        Self {
            secret_hosts: Vec::new(),
            ..self
        }
    }

    pub(crate) fn or_public(self) -> Self {
        if self.is_given() {
            return self;
        }

        Self {
            egress: Some(Network::Public),
            ..self
        }
    }

    // What the flags say, if there are any.
    pub(crate) fn choice(self) -> Result<Option<Egress>> {
        if let Some(policy) = self.egress_policy {
            return Ok(Some(Egress::Policy(policy)));
        }

        if self.allowed_hosts.is_empty() && self.secret_hosts.is_empty() {
            return Ok(self.egress.map(Egress::from));
        }

        if matches!(self.egress, Some(Network::None | Network::Closed)) {
            return Err(Error::invalid(
                "--secret-host goes with `--egress public`, or without --egress",
            ));
        }

        let allowed = Allowed {
            public: self.egress == Some(Network::Public),
            hosts: self.allowed_hosts.into_iter().collect(),
            secrets: self.secret_hosts.into_iter().collect(),
        };
        allowed.validate()?;
        Ok(Some(Egress::Allow(allowed)))
    }

    // What the flags change for a sandbox that has a network already: hosts are
    // added to its own, and the other flags replace them.
    pub(crate) fn change(self, denied: Vec<AllowedHost>) -> Result<Option<EgressChange>> {
        if self.egress.is_some() || self.egress_policy.is_some() {
            return Ok(self.choice()?.map(EgressChange::Set));
        }

        let edit = EgressEdit {
            allow: self.allowed_hosts.into_iter().collect(),
            secrets: self.secret_hosts.into_iter().collect(),
            deny: denied.into_iter().collect(),
        };
        Ok((!edit.is_empty()).then_some(EgressChange::Edit(edit)))
    }
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Show what a sandbox reached, what it was refused, and what is left of its limits"
    )]
    Status(TargetArgs),

    #[command(about = "Create or change an egress policy from a JSON file")]
    Put {
        name: Name,

        #[arg(long, help = "The policy in JSON")]
        file: PathBuf,

        #[arg(
            long,
            help = "The revision of the policy to change; required for a policy that exists, and refused once it has another"
        )]
        expect: Option<PolicyReference>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the egress policies")]
    Ls,

    #[command(about = "Show an egress policy, by name or as ID:REVISION for one revision")]
    Inspect { policy: EgressSelector },

    #[command(about = "Remove an egress policy that nothing uses, at the revision you name")]
    Rm {
        reference: PolicyReference,

        #[command(flatten)]
        request: RequestArgs,
    },
}

fn describe(out: &mut impl Write, status: &Status) -> io::Result<()> {
    if let Some(policy) = status.policy {
        writeln!(out, "policy: {policy}")?;
    }

    if let Some(left) = &status.left {
        writeln!(out, "requests left: {}", or_dash(left.requests))?;
        writeln!(out, "bytes left: {}", or_dash(left.bytes))?;
    }

    let mut reached = Table::new("HOST\tPORT\tCONNECTIONS\tREQUESTS\tBYTES");
    for host in &status.hosts {
        let traffic = &host.traffic;
        reached.row(format_args!(
            "{}\t{}\t{}\t{}\t{}",
            host.host, host.port, traffic.connections, traffic.requests, traffic.bytes
        ));
    }

    reached.write(out)?;
    if status.refusals.is_empty() {
        return Ok(());
    }

    let now = UnixMillis::now();
    let mut refused = Table::new("REFUSED\tPORT\tAGE\tREASON");
    for refusal in &status.refusals {
        refused.row(format_args!(
            "{}\t{}\t{}\t{}",
            refusal.host,
            or_dash(refusal.port),
            elapsed(refusal.at, now),
            refusal.reason
        ));
    }

    writeln!(out)?;
    refused.write(out)
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Status(args) => {
            let status: Status = client.get(&route::instance_egress(&args.target)).await?;
            output.show(&status, |out| describe(out, &status))?;
        }
        Command::Put {
            name,
            file,
            expect,
            request,
        } => {
            let bytes = read_bounded(File::open(file)?, MAX_DEFINITION_BYTES)?;
            let policy = serde_json::from_slice(&bytes)
                .map_err(|error| Error::invalid("invalid egress policy").with_source(error))?;
            let request = PutRequest {
                request_id: request.announce("egress change", output),
                expected: expect,
                policy,
            };
            request.policy.validate()?;
            let entry: Entry = client.post(&route::egress_name(&name), &request).await?;
            output.line(&entry, format_args!("{name}\t{}", entry.reference))?;
        }
        Command::Ls => {
            let entries: Vec<Entry> = client.list(route::EGRESS).await?;
            let mut table = Table::new("NAME\tREACH\tSECRETS\tREFERENCE");
            for entry in &entries {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}",
                    or_dash(entry.name.as_ref()),
                    entry.policy.reach.kind(),
                    entry.policy.secrets.len(),
                    entry.reference
                ));
            }

            output.table(&entries, table)?;
        }
        Command::Inspect { policy } => {
            let entry: Entry = client.get(&route::egress_policy(&policy)).await?;
            output.describe(&entry)?;
        }
        Command::Rm { reference, request } => {
            let request = RemoveRequest {
                request_id: request.announce("egress removal", output),
                reference,
            };
            let entry: Entry = client.post(route::EGRESS_REMOVE, &request).await?;
            output.line(&entry, or_dash(entry.name.as_ref()))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
