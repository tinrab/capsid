use std::{
    ffi::OsString, io::Write as _, os::unix::ffi::OsStrExt, path::PathBuf, process::ExitCode, str,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{AttemptId, Instance, Selector, api::route};
use clap::Args;

use crate::{cli::RequestArgs, output::Output};

const MAX_GUEST_PATH_BYTES: usize = 4096;

const ONE_GUEST_ENDPOINT: &str = "copy requires one local path and one INSTANCE:/absolute/path; prefix local names containing ':' with './'";

#[derive(Args)]
pub(crate) struct CopyArgs {
    source: OsString,

    destination: OsString,

    #[arg(long, help = "Copy only while this attempt runs")]
    attempt: Option<AttemptId>,

    #[command(flatten)]
    request: RequestArgs,
}

enum Endpoint {
    Local(PathBuf),

    Guest { target: Selector, path: Vec<u8> },
}

impl Endpoint {
    fn parse(value: OsString) -> Result<Self> {
        let bytes = value.as_bytes();
        let Some(colon) = bytes
            .iter()
            .position(|byte| *byte == b':')
            .filter(|colon| !bytes[..*colon].contains(&b'/'))
        else {
            return Ok(Self::Local(value.into()));
        };
        let target = str::from_utf8(&bytes[..colon])
            .map_err(|error| Error::invalid("instance selectors are UTF-8").with_source(error))?
            .parse()?;
        let path = bytes[colon + 1..].to_vec();
        if !path.starts_with(b"/")
            || path.len() > MAX_GUEST_PATH_BYTES
            || path.contains(&0)
            || path.split(|byte| *byte == b'/').any(|part| part == b"..")
        {
            return Err(Error::invalid(
                "guest copy paths must be absolute and cannot contain '..'",
            ));
        }
        Ok(Self::Guest { target, path })
    }
}

pub(crate) async fn run(args: CopyArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let source = Endpoint::parse(args.source)?;
    let destination = Endpoint::parse(args.destination)?;
    let ((Endpoint::Guest { target, .. }, Endpoint::Local(_))
    | (Endpoint::Local(_), Endpoint::Guest { target, .. })) = (&source, &destination)
    else {
        return Err(Error::invalid(ONE_GUEST_ENDPOINT));
    };
    // A sleeping sandbox wakes into a new attempt, which the copy names.
    let instance: Instance = client.post_empty(&route::instance_wake(target)).await?;
    let attempt = args.attempt.unwrap_or(instance.attempt);
    let request_id = args.request.announce_with(
        "copy",
        &format!("instance {} attempt {attempt}", instance.id),
        output,
    );
    let resource = route::instance_files(instance.id);

    let receipt = match (source, destination) {
        (Endpoint::Local(source), Endpoint::Guest { path, .. }) => {
            client
                .copy_into(&resource, request_id, Some(attempt), &source, path)
                .await?
        }
        (Endpoint::Guest { path, .. }, Endpoint::Local(destination)) => {
            client
                .copy_out(&resource, request_id, Some(attempt), path, &destination)
                .await?
        }
        _ => return Err(Error::invalid(ONE_GUEST_ENDPOINT)),
    };
    output.show(&receipt, |out| {
        writeln!(
            out,
            "copied {} entries ({} bytes)",
            receipt.entries, receipt.bytes
        )
    })?;
    Ok(ExitCode::SUCCESS)
}
