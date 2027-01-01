use std::{fmt, str::FromStr, time::Duration};

use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    NodeId, ProjectId, RequestId, Selector, api::route, cluster::Labels, placement::Rules, project,
    relocation::MoveRequest,
};
use clap::Args;

use crate::{cli::parse, output::Output};

#[derive(Clone, Copy, Args)]
pub(crate) struct RequestArgs {
    #[arg(
        long,
        help = "Give the request this ID, which a retry repeats to have it done once"
    )]
    request_id: Option<RequestId>,
}

impl RequestArgs {
    // Announce the identity on stderr so an interrupted command can be retried
    // with the same request.
    pub(crate) fn announce(self, what: &str, output: Output) -> RequestId {
        self.announce_with(what, "", output)
    }

    pub(crate) fn announce_with(self, what: &str, details: &str, output: Output) -> RequestId {
        let id = self.resolve();
        output.announce(what, id, details);
        id
    }

    pub(crate) fn resolve(self) -> RequestId {
        self.request_id.unwrap_or_else(RequestId::new)
    }
}

// How long a command that always waits does so.
#[derive(Clone, Copy, Args)]
pub(crate) struct TimeoutArgs {
    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long to wait, such as 10m"
    )]
    timeout: Option<Duration>,
}

impl TimeoutArgs {
    pub(crate) fn chosen(self) -> Option<Duration> {
        self.timeout
    }

    pub(crate) fn or(self, default: Duration) -> Duration {
        self.timeout.unwrap_or(default)
    }
}

// Whether, and how long, a command waits for what it starts.
#[derive(Clone, Copy, Args)]
pub(crate) struct WaitArgs {
    #[arg(short = 'd', long, help = "Return without waiting for the result")]
    detach: bool,

    #[arg(
        long,
        value_parser = parse::duration,
        conflicts_with = "detach",
        help = "How long to wait, such as 10m"
    )]
    timeout: Option<Duration>,
}

impl WaitArgs {
    // `None` when the command detaches.
    pub(crate) fn or(self, default: Duration) -> Option<Duration> {
        (!self.detach).then(|| self.timeout.unwrap_or(default))
    }
}

// Consent to what destroys data.
#[derive(Clone, Copy, Args)]
pub(crate) struct ConfirmArgs {
    #[arg(long, help = "Confirm what can't be undone")]
    yes: bool,
}

impl ConfirmArgs {
    pub(crate) fn given(self) -> bool {
        self.yes
    }

    // `loss` names what goes, such as "the bucket and every object in it".
    pub(crate) fn require(self, loss: &str) -> Result<()> {
        if self.yes {
            return Ok(());
        }
        Err(Error::invalid(format!(
            "this deletes {loss} and can't be undone; pass --yes to continue"
        )))
    }
}

#[derive(Args)]
pub(crate) struct MoveArgs {
    pub(crate) target: Selector,

    #[arg(long, help = "The worker to move to; Capsid picks one without it")]
    node: Option<NodeId>,

    #[arg(
        long,
        help = "Move a replica even when its workload's disruption budget does not allow taking it down"
    )]
    force: bool,

    #[command(flatten)]
    pub(crate) wait: WaitArgs,

    #[command(flatten)]
    request: RequestArgs,
}

impl MoveArgs {
    pub(crate) fn request(&self, what: &str, output: Output) -> MoveRequest {
        MoveRequest {
            request_id: self.request.announce(what, output),
            node: self.node,
            force: self.force,
        }
    }
}

// Which workers an instance may start on.
#[derive(Args)]
pub(crate) struct PlacementArgs {
    #[arg(long, help = "The worker it runs on, from `capsid cluster nodes`")]
    pub(crate) node: Option<NodeId>,

    #[arg(
        long = "label",
        value_name = "KEY=VALUE",
        value_parser = parse::label,
        help = "Only a worker with this label; repeat for several"
    )]
    pub(crate) labels: Vec<(String, String)>,

    #[arg(
        long = "tolerate",
        value_name = "KEY=VALUE",
        value_parser = parse::label,
        help = "A worker taint that the instance tolerates; repeat for several"
    )]
    pub(crate) tolerate: Vec<(String, String)>,
}

impl PlacementArgs {
    pub(crate) fn is_empty(&self) -> bool {
        self.node.is_none() && self.labels.is_empty() && self.tolerate.is_empty()
    }

    pub(crate) fn rules(self) -> Result<Rules> {
        self.over(Rules::default())
    }

    // Each flag replaces what a definition says about the same rule.
    pub(crate) fn over(self, mut rules: Rules) -> Result<Rules> {
        if self.node.is_some() {
            rules.node = self.node;
        }

        if !self.labels.is_empty() {
            rules.labels = Labels::from_pairs(self.labels)?;
        }

        if !self.tolerate.is_empty() {
            rules.tolerate = Labels::from_pairs(self.tolerate)?;
        }
        Ok(rules)
    }
}

#[derive(Args)]
pub(crate) struct StateDirArgs {
    #[arg(long, help = "The state directory to act on")]
    pub(crate) state_dir: StateRoot,
}

#[derive(Args)]
pub(crate) struct TargetArgs {
    pub(crate) target: Selector,
}

// A project by its ID, or by its path from the caller's own project. It
// displays as one segment of a route.
#[derive(Debug, Clone)]
pub(crate) struct ProjectTarget(String);

impl FromStr for ProjectTarget {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value.parse::<ProjectId>().is_err() {
            project::path_names(value)?;
        }
        Ok(Self(value.to_owned()))
    }
}

impl ProjectTarget {
    // As it was written, for a request's body or query.
    pub(crate) fn into_named(self) -> String {
        self.0
    }
}

impl fmt::Display for ProjectTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&route::project_target(&self.0))
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_project_target_is_one_route_segment() -> Result {
        assert_eq!("x/acme".parse::<ProjectTarget>()?.to_string(), "x%2Facme");
        let id = ProjectId::DEFAULT.to_string();
        assert_eq!(id.parse::<ProjectTarget>()?.to_string(), id);
        assert!("x/../y".parse::<ProjectTarget>().is_err());
        assert!("x?y".parse::<ProjectTarget>().is_err());
        Ok(())
    }
}
