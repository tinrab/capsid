use std::{
    io::{self, IsTerminal, Write},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    api::route,
    top::{Gpus, Group, Held, Top},
    usage::MILLI,
};
use clap::Args;
use tokio::time;

use crate::{
    cli::parse,
    output::{Output, Table, stdout},
};

const CLEAR_SCREEN: &str = "\x1b[H\x1b[2J";

#[derive(Args)]
pub(crate) struct TopArgs {
    #[arg(long, default_value = "1s", value_parser = parse::duration, help = "How often to read it")]
    interval: Duration,

    #[arg(
        long,
        help = "Print it once and exit, which is also what happens without a terminal or with --json"
    )]
    once: bool,
}

pub(crate) async fn run(args: TopArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let once = args.once || output.json || !io::stdout().is_terminal();
    loop {
        let top: Top = client.get(route::TOP).await?;
        if output.json {
            output.describe(&top)?;
            return Ok(ExitCode::SUCCESS);
        }

        let (workers, groups) = (workers(&top), groups(client, &top.groups).await?);
        let mut out = stdout().lock();
        if !once {
            write!(out, "{CLEAR_SCREEN}")?;
        }

        write!(out, "{}\n{}", workers.aligned(), groups.aligned())?;
        out.flush()?;
        drop(out);
        if once {
            return Ok(ExitCode::SUCCESS);
        }

        time::sleep(args.interval).await;
    }
}

fn workers(top: &Top) -> Table {
    let mut table = Table::new(
        "WORKER\tSTATE\tSANDBOXES\tVCPUS\tCPU USED\tMEMORY MIB\tRESERVED\tGRANTED\tMEMORY USED\tGPUS\tGPU BUSY\tGPU MEMORY",
    );
    for worker in &top.workers {
        let held = &worker.held;
        table.row(format_args!(
            "{}\t{}\t{}\t{}/{}\t{}/{}\t{}/{}\t{}/{}\t{}\t{}\t{}/{}\t{}",
            worker.node,
            if worker.online { "online" } else { "offline" },
            held.sandboxes(),
            held.vcpus,
            worker.vcpus,
            cpus(held),
            worker.cores,
            held.memory_mib,
            worker.memory_sizes_mib,
            held.memory_reserved_mib,
            worker.memory_mib,
            worker.memory_granted_mib,
            held.used.memory_mib,
            held.gpus.count,
            worker.gpus,
            gpu_use(held.gpus),
        ));
    }
    table
}

async fn groups(client: &Client, groups: &[Group]) -> Result<Table> {
    let mut table = Table::listing(
        client,
        "KIND\tNAME\tSTARTING\tRUNNING\tSTALLED\tOFFLINE\tWAITING\tCALLS\tQUEUED\tCPU USED\tMEMORY USED\tGPUS\tGPU BUSY\tGPU MEMORY\tWORKERS",
    )
    .await?;
    for group in groups {
        let held = group.held();
        let (running, queued) = group.calls.map_or_else(
            || ("-".to_owned(), "-".to_owned()),
            |calls| (calls.running.to_string(), calls.queued.to_string()),
        );
        table.project_row(
            group.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{running}\t{queued}\t{}\t{}\t{}\t{}\t{}",
                group.kind,
                group.name,
                held.starting,
                held.running,
                held.stalled,
                group.offline,
                group.waiting,
                cpus(&held),
                held.used.memory_mib,
                held.gpus.count,
                gpu_use(held.gpus),
                group.workers.len(),
            ),
        );
    }
    Ok(table)
}

// How busy the GPUs are on average, and the MiB that are used on them.
fn gpu_use(gpus: Gpus) -> String {
    match gpus.busy_percent.checked_div(gpus.count) {
        Some(busy) => format!("{busy}%\t{}", gpus.memory_mib),
        None => "-\t-".to_owned(),
    }
}

fn cpus(held: &Held) -> String {
    const TENTH: u64 = MILLI / 10;
    let milli = u64::from(held.used.cpu_milli);
    format!("{}.{}", milli / MILLI, milli % MILLI / TENTH)
}
