use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
    process::ExitCode,
    str::FromStr,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Instance, InstanceId, Selector, api::route, function, workload, workload::State,
};
use serde::Serialize;
use tokio::time;

use crate::{
    instance::logs::Log,
    output::{self, Output},
};

const FOLLOW_INTERVAL: Duration = Duration::from_millis(500);

// Enough to tell the sandboxes of one function apart.
const LABEL_CHARS: usize = 8;

const FUNCTION: &str = "function/";

const SERVICE: &str = "service/";

// Whose logs to print.
#[derive(Debug, Clone)]
pub(crate) enum Target {
    Instance(Selector),

    // All that a function's sandboxes wrote, or a service's replicas.
    Function(Selector),

    Service(Selector),
}

impl FromStr for Target {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if let Some(name) = text.strip_prefix(FUNCTION) {
            return Ok(Self::Function(name.parse()?));
        }

        if let Some(name) = text.strip_prefix(SERVICE) {
            return Ok(Self::Service(name.parse()?));
        }
        Ok(Self::Instance(text.parse()?))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Writer {
    instance: InstanceId,

    attempt: AttemptId,
}

#[derive(Default)]
struct Read {
    offset: u64,

    // A line that isn't finished.
    open: Vec<u8>,
}

// Those that wrote something, the ones that ended first, with what to call them.
async fn writers(client: &Client, target: &Target) -> Result<Vec<(Writer, String)>> {
    let mut writers = Vec::new();
    let mut live = Vec::new();
    match target {
        Target::Instance(_) => {}
        Target::Function(name) => {
            let function: function::Inspection = client.get(&route::function(name)).await?;
            let mut seen = BTreeSet::new();
            for place in function.calls.iter().rev().filter_map(|call| call.place) {
                let writer = Writer {
                    instance: place.instance,
                    attempt: place.attempt,
                };
                if seen.insert(writer) {
                    writers.push((writer, short(place.instance)));
                }
            }

            live.extend(
                function
                    .runners
                    .iter()
                    .filter_map(|runner| runner.instance)
                    .map(|instance| (instance, short(instance))),
            );
        }
        Target::Service(name) => {
            let service: workload::Inspection = client.get(&route::workload(name)).await?;
            live.extend(service.workload.replicas.iter().filter_map(
                |replica| match replica.state {
                    State::Bound { instance } => Some((instance, replica.ordinal.to_string())),
                    _ => None,
                },
            ));
        }
    }

    let instances: Vec<Instance> = client.list(route::INSTANCES).await?;
    for (id, label) in live {
        let Some(instance) = instances.iter().find(|instance| instance.id == id) else {
            continue;
        };
        let writer = Writer {
            instance: id,
            attempt: instance.attempt,
        };
        if !writers.iter().any(|(known, _)| *known == writer) {
            writers.push((writer, label));
        }
    }
    Ok(writers)
}

fn short(instance: InstanceId) -> String {
    // The start of an ID is a time, which sandboxes may share.
    let id = instance.to_string();
    id.chars().skip(id.len() - LABEL_CHARS).collect()
}

async fn read(client: &Client, writer: Writer, read: &mut Read) -> Result<bool> {
    let log = Log {
        instance: writer.instance,
        attempt: writer.attempt,
        serial: false,
    };
    let page = match log.read(client, read.offset, Duration::ZERO).await {
        Ok(page) => page,
        // It hasn't started, or its log is gone.
        Err(error)
            if matches!(
                error.category(),
                Category::NotFound | Category::Busy | Category::Conflict
            ) =>
        {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    read.offset = page.next;
    read.open.extend_from_slice(&page.bytes);
    Ok(!page.bytes.is_empty())
}

// A line of `capsid logs --json` for the sandboxes of a function or service.
#[derive(Serialize)]
struct Line<'a> {
    sandbox: &'a str,

    line: Cow<'a, str>,
}

fn write_line(out: &mut impl Write, label: &str, line: &[u8], output: Output) -> io::Result<()> {
    if output.json {
        let line = Line {
            sandbox: label,
            line: String::from_utf8_lossy(line),
        };
        return output::json(out, &line, false);
    }

    write!(out, "{label} | ")?;
    out.write_all(line)?;
    writeln!(out)
}

fn print(label: &str, read: &mut Read, rest: bool, output: Output) -> Result<()> {
    let mut out = output::stdout();
    while let Some(end) = read.open.iter().position(|byte| *byte == b'\n') {
        let line: Vec<u8> = read.open.drain(..=end).collect();
        write_line(&mut out, label, &line[..end], output)?;
    }

    if rest && !read.open.is_empty() {
        write_line(&mut out, label, &read.open, output)?;
        read.open.clear();
    }

    out.flush()?;
    Ok(())
}

pub(crate) async fn run(
    client: &Client,
    target: &Target,
    follow: bool,
    output: Output,
) -> Result<ExitCode> {
    let mut known: BTreeMap<Writer, Read> = BTreeMap::new();
    loop {
        for (writer, label) in writers(client, target).await? {
            let progress = known.entry(writer).or_default();
            while read(client, writer, progress).await? {
                print(&label, progress, false, output)?;
            }

            print(&label, progress, !follow, output)?;
        }

        if !follow {
            return Ok(ExitCode::SUCCESS);
        }

        time::sleep(FOLLOW_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result as Tested;

    use super::*;

    #[test]
    fn test_a_target_is_an_instance_unless_it_names_a_kind() -> Tested {
        assert!(matches!("web".parse()?, Target::Instance(_)));
        assert!(matches!("service/web".parse()?, Target::Service(_)));
        assert!(matches!("function/embed".parse()?, Target::Function(_)));
        assert!("pool/web".parse::<Target>().is_err());
        Ok(())
    }
}
