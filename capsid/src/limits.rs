use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::api::{Health, route};

use crate::output::Output;

pub(crate) async fn run(client: &Client, output: Output) -> Result<ExitCode> {
    let health: Health = client.get(route::HEALTH).await?;
    output.describe(&health.limits)?;
    Ok(ExitCode::SUCCESS)
}
