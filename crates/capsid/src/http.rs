use std::{error, io, process::ExitCode};

use capsid_client::Attachment;
use capsid_error::{Error, Result};
use capsid_host::net;
use http_body_util::BodyExt as _;
use hyper::{
    Request, Response,
    body::{Body, Bytes},
};

pub(crate) fn check_request(method: &str, path: &str) -> Result<()> {
    if !path.starts_with('/') || path.contains(['\r', '\n', ' ']) {
        return Err(Error::invalid(
            "the request path starts with / and has no spaces",
        ));
    }

    if method.is_empty() || !method.bytes().all(|byte| byte.is_ascii_uppercase()) {
        return Err(Error::invalid(
            "the request method is an uppercase word such as GET",
        ));
    }
    Ok(())
}

// Sends one request and prints the body of its response as it arrives.
pub(crate) async fn exchange(
    remote: Attachment,
    request: Request<net::body::Body>,
) -> Result<ExitCode> {
    let unanswered = |error| Error::busy("the guest did not answer").with_source(error);
    let mut sender = net::handshake(remote).await?;
    let response = sender.send_request(request).await.map_err(unanswered)?;
    print_response(response, &mut io::stdout()).await
}

// Prints the body of a response as it arrives, and its status when it is no
// success.
pub(crate) async fn print_response<B>(
    response: Response<B>,
    out: &mut impl io::Write,
) -> Result<ExitCode>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: error::Error + Send + Sync + 'static,
{
    let status = response.status();
    let mut body = response.into_body();
    while let Some(frame) = body.frame().await {
        let frame =
            frame.map_err(|error| Error::busy("the response broke off").with_source(error))?;
        if let Some(data) = frame.data_ref() {
            out.write_all(data)?;
            out.flush()?;
        }
    }

    if (200..400).contains(&status.as_u16()) {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!("HTTP status {}", status.as_u16());
        Ok(ExitCode::FAILURE)
    }
}
