// What a check does, wherever the database runs.

use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_check::{Kind, MAX_CLIENTS, MAX_SEEDS, Plan, Service, Step};
use capsid_core::{len_u64, millis};
use capsid_error::{Error, Result};
use capsid_model::{Name, private_network::ServicePort, publication::random_turn};
use clap::Args;

use crate::{check::failed, cli::parse};

// Seeds that nobody chose are short enough to type.
const MAX_CHOSEN_SEED: u64 = 1_000_000;

#[derive(Args)]
pub(crate) struct CheckArgs {
    #[arg(
        long = "for",
        value_name = "TIME",
        value_parser = parse::duration,
        default_value = "2m",
        help = "About how long each run takes, 45s to 1h; with --steps, as long as these say"
    )]
    duration: Duration,

    #[arg(
        long,
        help = "What the operations and the faults follow from; a random one unless set"
    )]
    seed: Option<u64>,

    #[arg(
        long,
        value_name = "COUNT",
        default_value = "1",
        value_parser = clap::value_parser!(u16).range(1..=i64::from(MAX_SEEDS)),
        help = "How many runs to make, each with the next seed; the first that finds a violation or gets stuck is the last"
    )]
    seeds: u16,

    #[arg(
        long,
        value_name = "FILE",
        help = "The faults to inject instead of those of the seed, one JSON object on each line, as in the `steps-SEED.jsonl` of an earlier run"
    )]
    steps: Option<PathBuf>,

    #[arg(
        long,
        default_value = "8",
        value_parser = clap::value_parser!(u16).range(1..=i64::from(MAX_CLIENTS)),
        help = "How many clients use the database at once"
    )]
    clients: u16,

    #[arg(
        long,
        value_name = "DIRECTORY",
        help = "Where the history and the steps of each run go; without it they are kept only if a run finds something"
    )]
    out: Option<PathBuf>,
}

pub(crate) fn service(at: &ServicePort) -> Result<Service> {
    Ok(Service {
        workload: at.service.as_str().parse()?,
        port: at.port,
    })
}

impl CheckArgs {
    pub(crate) fn plan(
        &self,
        database: Service,
        ledger: Option<Name>,
        follower: Option<Service>,
        without: Vec<Kind>,
    ) -> Result<Plan> {
        let first = self
            .seed
            .unwrap_or_else(|| len_u64(random_turn()) % MAX_CHOSEN_SEED);
        let plan = Plan {
            database,
            ledger,
            follower,
            clients: self.clients,
            duration_ms: millis(self.duration),
            seeds: (0..u64::from(self.seeds))
                .map(|number| first.wrapping_add(number))
                .collect(),
            without,
            steps: self.steps()?,
        };
        plan.check().map_err(failed)?;
        Ok(plan)
    }

    pub(crate) fn out(&self) -> Option<&Path> {
        self.out.as_deref()
    }

    fn steps(&self) -> Result<Option<Vec<Step>>> {
        let Some(path) = &self.steps else {
            return Ok(None);
        };
        let text = fs::read_to_string(path)?;
        (1..)
            .zip(text.lines())
            .filter(|(_, line)| !line.trim().is_empty())
            .map(|(number, line)| {
                serde_json::from_str(line).map_err(|error| {
                    Error::invalid(format!("line {number} of {} isn't a step", path.display()))
                        .with_source(error)
                })
            })
            .collect::<Result<_>>()
            .map(Some)
    }
}
