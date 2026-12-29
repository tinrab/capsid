use std::{fs::File, path::PathBuf, process::ExitCode};

use capsid_client::{Client, Query};
use capsid_egress::{
    access::{Definition, Entry, PutRequest, RemoveRequest},
    grants::{Grant, Inspection, OperationFilter, OperationPage},
};
use capsid_error::{Error, Result};
use capsid_model::{
    Egress, EgressGrantId, EgressPolicy, EgressSelector, IdempotentRequest, Name, PolicyReference,
    RequestId, Validate,
    api::route,
    egress::{Allowed, AllowedHost},
};
use capsid_protocol::read_bounded;
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs, parse},
    definition::MAX_DEFINITION_BYTES,
    output::{Output, Table, or_dash},
};

const BROKERED: &str = "brokered:";

// Where what a command starts may connect. A command that isn't cut off by
// default says so in its own help of `--egress`.
#[derive(Clone, Default, Args)]
pub(crate) struct EgressArgs {
    #[arg(
        long,
        help = "Where it may connect: `none`, which is the default, or `public`"
    )]
    egress: Option<EgressPolicy>,

    #[arg(
        long,
        conflicts_with = "egress",
        help = "The egress policy it follows, by name or ID:REVISION"
    )]
    egress_policy: Option<String>,

    #[arg(
        long = "allow-host",
        value_name = "HOST[:PORT]",
        conflicts_with_all = ["egress", "egress_policy"],
        help = "A host it may reach, at port 443 unless you name one; `*.example.com` is every host below example.com; repeat for several"
    )]
    allowed_hosts: Vec<AllowedHost>,

    #[arg(
        long = "broker",
        value_name = "NAME=SECRET@HOST[:PORT][:HEADER]",
        conflicts_with = "egress_policy",
        help = "An API it calls at $CAPSID_BROKER_URL/NAME without having the key: Capsid adds the secret to each request, in the header `authorization` unless you name x-api-key; repeat for several. It may reach nothing else, except with --allow-host or `--egress public`"
    )]
    brokers: Vec<String>,
}

impl EgressArgs {
    pub(crate) fn is_given(&self) -> bool {
        self.egress.is_some()
            || self.egress_policy.is_some()
            || !self.allowed_hosts.is_empty()
            || !self.brokers.is_empty()
    }

    pub(crate) fn has_network(&self) -> bool {
        self.is_given() && (self.egress != Some(EgressPolicy::None) || !self.brokers.is_empty())
    }

    pub(crate) fn or_public(self) -> Self {
        if self.is_given() {
            return self;
        }

        Self {
            egress: Some(EgressPolicy::Public),
            ..self
        }
    }

    // What the flags say, if there are any.
    pub(crate) async fn choice(self, client: &Client) -> Result<Option<Egress>> {
        if let Some(policy) = &self.egress_policy {
            return Ok(Some(selection(client, policy).await?.into()));
        }

        if let Some(policy) = self.egress
            && self.brokers.is_empty()
        {
            return Ok(Some(policy.into()));
        }

        if self.egress.is_some_and(|policy| policy.policy().is_some()) {
            return Err(Error::invalid(
                "--broker goes with `--egress public`, or without --egress",
            ));
        }

        let brokers = parse::pairs(
            "--broker",
            "NAME=SECRET@HOST[:PORT][:HEADER]",
            self.brokers,
            |broker| Ok(broker.parse()?),
        )?;
        let allowed = Allowed {
            public: self.egress == Some(EgressPolicy::Public),
            hosts: self.allowed_hosts.into_iter().collect(),
            brokers: brokers
                .into_iter()
                .map(|(name, broker)| Ok((Name::create(name)?, broker)))
                .collect::<Result<_>>()?,
        };
        Ok((!allowed.is_empty()).then_some(Egress::Allow(allowed)))
    }
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Show an instance's egress grant and what is left of its limits")]
    Status(TargetArgs),

    #[command(about = "Show a grant, with --details its policy and open operations too")]
    Grant {
        id: EgressGrantId,

        #[arg(
            long,
            help = "Show the policy, what is left, and the open operations too"
        )]
        details: bool,
    },

    #[command(about = "List the operations of a grant")]
    Operations {
        id: EgressGrantId,

        #[arg(long, help = "Start after this operation, for the next page")]
        after: Option<RequestId>,

        #[arg(
            long,
            default_value = "all",
            value_name = "all|open|closed|uncertain",
            help = "Only the operations in this state"
        )]
        state: OperationFilter,
    },

    #[command(about = "Revoke a grant, which ends the instance's egress under it")]
    Revoke {
        id: EgressGrantId,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Create or change an egress entry from a JSON file")]
    Put {
        name: Name,

        #[arg(long, help = "A policy or a broker route in JSON")]
        file: PathBuf,

        #[arg(
            long,
            help = "The revision of the entry to change; required for an entry that exists, and refused once it has another"
        )]
        expect: Option<PolicyReference>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the egress entries")]
    Ls,

    #[command(about = "Show an egress entry, by name or as ID:REVISION for one revision")]
    Inspect { entry: EgressSelector },

    #[command(about = "Remove an egress entry at the revision you name")]
    Rm {
        reference: PolicyReference,

        #[command(flatten)]
        request: RequestArgs,
    },
}

// A policy selector is a name or `ID:REVISION`, optionally prefixed with
// `brokered:` to route the instance's traffic through the broker.
async fn selection(client: &Client, selector: &str) -> Result<EgressPolicy> {
    let (brokered, selector) = match selector.strip_prefix(BROKERED) {
        Some(selector) => (true, selector),
        None => (false, selector),
    };
    let selector: EgressSelector = selector.parse()?;
    let entry: Entry = client.get(&route::egress_policy(&selector)).await?;
    if !matches!(entry.definition, Definition::Policy(_)) {
        return Err(Error::invalid(
            "egress requires a policy, not a broker route",
        ));
    }
    Ok(if brokered {
        EgressPolicy::Brokered(entry.reference)
    } else {
        EgressPolicy::Restricted(entry.reference)
    })
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Status(args) => {
            let path = route::instance_egress(&args.target);
            let inspection: Inspection = client.get(&path).await?;
            output.describe(&inspection)?;
        }
        Command::Grant { id, details: true } => {
            let inspection: Inspection = client.get(&route::egress_grant_inspection(id)).await?;
            output.describe(&inspection)?;
        }
        Command::Grant { id, details: false } => {
            let grant: Grant = client.get(&route::egress_grant(id)).await?;
            output.describe(&grant)?;
        }
        Command::Operations { id, after, state } => {
            let query = Query::new(route::egress_grant_operations(id))
                .with("state", state)
                .with_some("after", after);
            let page: OperationPage = client.get(&query.into_path()).await?;
            output.describe(&page)?;
        }
        Command::Revoke { id, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("egress revocation", output),
            };
            let grant: Grant = client
                .post(&route::egress_grant_revoke(id), &request)
                .await?;
            output.line(&grant, id)?;
        }
        Command::Put {
            name,
            file,
            expect,
            request,
        } => {
            let bytes = read_bounded(File::open(file)?, MAX_DEFINITION_BYTES)?;
            let definition: Definition = serde_json::from_slice(&bytes)
                .map_err(|error| Error::invalid("invalid network definition").with_source(error))?;
            definition.validate()?;
            let request = PutRequest {
                request_id: request.announce("egress change", output),
                expected: expect,
                definition,
            };
            let entry: Entry = client.post(&route::egress_name(&name), &request).await?;
            output.line(&entry, format_args!("{name}\t{}", entry.reference))?;
        }
        Command::Ls => {
            let entries: Vec<Entry> = client.list(route::EGRESS).await?;
            let mut table = Table::new("NAME\tKIND\tREFERENCE");
            for entry in &entries {
                let kind = match entry.definition {
                    Definition::Policy(_) => "policy",
                    Definition::Broker(_) => "broker",
                };
                table.row(format_args!(
                    "{}\t{kind}\t{}",
                    or_dash(entry.name.as_ref()),
                    entry.reference
                ));
            }

            output.table(&entries, table)?;
        }
        Command::Inspect { entry } => {
            let entry: Entry = client.get(&route::egress_policy(&entry)).await?;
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
