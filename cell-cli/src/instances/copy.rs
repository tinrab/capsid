use std::{ffi::OsString, os::unix::ffi::OsStrExt, path::PathBuf, str};

use cell::{
    client::{Client, route},
    error::{Error, Result},
};
use cell_model::{AttemptId, Instance};
use clap::Args;

use super::path;
use crate::{cli::RequestArgs, output};

const MAX_GUEST_PATH_BYTES: usize = 4096;

const ONE_GUEST_ENDPOINT: &str = "copy requires one local path and one INSTANCE:/absolute/path; prefix local names containing ':' with './'";

#[derive(Args)]
pub(crate) struct CopyArgs {
    source: OsString,

    destination: OsString,

    #[arg(long)]
    attempt: Option<AttemptId>,

    #[command(flatten)]
    request: RequestArgs,
}

enum Endpoint {
    Local(PathBuf),

    Guest { target: String, path: Vec<u8> },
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
            .map_err(|_| Error::invalid("instance selectors are UTF-8"))?
            .to_owned();
        path(&target)?;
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

pub(crate) async fn run(client: &Client, args: CopyArgs, json: bool) -> Result<()> {
    let source = Endpoint::parse(args.source)?;
    let destination = Endpoint::parse(args.destination)?;
    let target = match (&source, &destination) {
        (Endpoint::Guest { target, .. }, Endpoint::Local(_))
        | (Endpoint::Local(_), Endpoint::Guest { target, .. }) => target,
        _ => return Err(Error::invalid(ONE_GUEST_ENDPOINT)),
    };
    let instance: Instance = client.get(&path(target)?).await?;
    let attempt = args.attempt.unwrap_or(instance.attempt);
    let request_id = args.request.resolve();
    let resource = format!("{}/files", route::item(route::INSTANCES, instance.id));
    if !json {
        eprintln!(
            "copy request {request_id} instance {} attempt {attempt}",
            instance.id
        );
    }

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
    if json {
        output::print_json(&receipt)?;
    } else {
        eprintln!(
            "copied {} entries ({} bytes)",
            receipt.entries, receipt.bytes
        );
    }
    Ok(())
}
