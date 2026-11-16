use std::{ffi::OsString, io, os::unix::ffi::OsStrExt, path::PathBuf, str};

use cell::{
    client::Client,
    domain::{AttemptId, Instance, RequestId},
};

use crate::output;

enum Endpoint {
    Local(PathBuf),
    Guest { target: String, path: Vec<u8> },
}

impl Endpoint {
    fn parse(value: OsString) -> io::Result<Self> {
        let bytes = value.as_bytes();
        if let Some(colon) = bytes.iter().position(|byte| *byte == b':')
            && !bytes[..colon].contains(&b'/')
        {
            let target = str::from_utf8(&bytes[..colon])
                .map_err(io::Error::other)?
                .to_owned();
            crate::instance_path(&target)?;
            let path = bytes[colon + 1..].to_vec();
            if !path.starts_with(b"/")
                || path.len() > 4096
                || path.contains(&0)
                || path.split(|byte| *byte == b'/').any(|part| part == b"..")
            {
                return Err(io::Error::other(
                    "guest copy paths must be absolute and cannot contain '..'",
                ));
            }
            Ok(Self::Guest { target, path })
        } else {
            Ok(Self::Local(value.into()))
        }
    }
}

pub(crate) async fn run(
    client: &Client,
    source: OsString,
    destination: OsString,
    request_id: RequestId,
    attempt: Option<AttemptId>,
    json: bool,
) -> io::Result<()> {
    let source = Endpoint::parse(source)?;
    let destination = Endpoint::parse(destination)?;
    let target = match (&source, &destination) {
        (Endpoint::Guest { target, .. }, Endpoint::Local(_))
        | (Endpoint::Local(_), Endpoint::Guest { target, .. }) => target,
        _ => {
            return Err(io::Error::other(
                "copy requires one local path and one INSTANCE:/absolute/path; prefix local names containing ':' with './'",
            ));
        }
    };
    let instance: Instance = client.get(&crate::instance_path(target)?).await?;
    let selected_attempt = attempt.unwrap_or(instance.attempt);
    let expected_attempt = Some(selected_attempt);
    let resource = format!("{}/files", crate::instance_path(&instance.id.to_string())?);
    eprintln!(
        "copy request {request_id} instance {} attempt {selected_attempt}",
        instance.id
    );
    let receipt = match (source, destination) {
        (Endpoint::Local(source), Endpoint::Guest { path, .. }) => {
            client
                .copy_into(&resource, request_id, expected_attempt, &source, path)
                .await?
        }
        (Endpoint::Guest { path, .. }, Endpoint::Local(destination)) => {
            client
                .copy_out(&resource, request_id, expected_attempt, path, &destination)
                .await?
        }
        _ => {
            return Err(io::Error::other(
                "copy requires one local path and one INSTANCE:/absolute/path; prefix local names containing ':' with './'",
            ));
        }
    };
    if json {
        output::json(&mut output::stdout(), &receipt, false)?;
    } else {
        eprintln!(
            "copied {} entries ({} bytes)",
            receipt.entries, receipt.bytes
        );
    }
    Ok(())
}
