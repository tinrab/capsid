use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    RequestId,
    api::route,
    image::build::{Build, State},
};

use crate::output::{Output, Table, or_dash};

pub(crate) async fn list(client: &Client, output: Output) -> Result<()> {
    let builds: Vec<Build> = client.get(route::IMAGE_BUILDS).await?;
    let mut table = Table::listing(client, "ID\tNAME\tSTATE\tSANDBOX\tBY\tCREATED").await?;
    for build in &builds {
        table.project_row(
            build.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}\t{}",
                build.id(),
                build.request.name,
                describe(&build.state),
                or_dash(build.instance),
                or_dash(build.created_by.as_ref()),
                build.created_at.timestamp(),
            ),
        );
    }

    output.table(&builds, table)?;
    Ok(())
}

pub(crate) fn describe(state: &State) -> String {
    let kind = state.kind();
    match state {
        State::Waiting {
            reason: Some(reason),
        }
        | State::Failed { reason, .. } => format!("{kind}: {reason}"),
        State::Built { image } => format!("{kind}: {image}"),
        _ => kind.to_string(),
    }
}

pub(crate) async fn cancel(client: &Client, id: RequestId, output: Output) -> Result<()> {
    let build: Build = client.post(&route::image_build_cancel(id), &()).await?;
    output.line(&build, describe(&build.state))?;
    Ok(())
}
