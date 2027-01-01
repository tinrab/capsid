use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{api::route, placement::Pending, time::UnixMillis};

use crate::output::{Output, Table};

pub(crate) async fn run(client: &Client, output: Output) -> Result<ExitCode> {
    let pending: Vec<Pending> = client.get(route::PENDING).await?;
    let mut table = Table::listing(
        client,
        "POSITION\tKIND\tNAME\tCLASS\tPRIORITY\tWAITED\tREASON",
    )
    .await?;
    let now = UnixMillis::now();
    for waiting in &pending {
        table.project_row(
            waiting.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                waiting.position,
                waiting.kind,
                waiting.name,
                waiting.class,
                waiting.priority.get(),
                waited(now.duration_since(waiting.since)),
                waiting.blocked.reason
            ),
        );
    }

    output.table(&pending, table)?;
    Ok(ExitCode::SUCCESS)
}

fn waited(time: Duration) -> String {
    const MINUTE: u64 = 60;
    match time.as_secs() {
        seconds if seconds < MINUTE => format!("{seconds}s"),
        seconds => format!("{}m{}s", seconds / MINUTE, seconds % MINUTE),
    }
}
