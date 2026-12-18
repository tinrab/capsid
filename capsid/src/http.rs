use std::{error, io, process::ExitCode};

use capsid_client::Attachment;
use capsid_error::{Error, Result};
use http_body_util::{BodyExt as _, Full};
use hyper::{
    Request, Response,
    body::{Body, Bytes},
    client::conn::http1,
};
use hyper_util::rt::TokioIo;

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
    request: Request<Full<Bytes>>,
) -> Result<ExitCode> {
    let unanswered = |error| Error::busy("the guest did not answer").with_source(error);
    let (mut sender, connection) = http1::handshake(TokioIo::new(remote))
        .await
        .map_err(unanswered)?;
    // It ends with the response.
    tokio::spawn(connection);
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

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, duplex};

    use super::*;

    // What printing the response that `bytes` hold gives, when the server
    // then closes the connection.
    async fn printed(bytes: &[u8]) -> Result<(bool, Vec<u8>)> {
        let (near, mut far) = duplex(1024);
        let (mut sender, connection) = http1::handshake(TokioIo::new(near)).await?;
        tokio::spawn(connection);
        let request = Request::get("/").body(Full::new(Bytes::new()))?;
        let response = sender.send_request(request);
        // The client takes no answer before its request is out.
        far.read_buf(&mut Vec::new()).await?;
        far.write_all(bytes).await?;
        let response = response.await?;
        drop(far);
        let mut out = Vec::new();
        let whole = print_response(response, &mut out).await.is_ok();
        Ok((whole, out))
    }

    #[tokio::test]
    async fn test_a_response_that_breaks_off_fails_after_what_arrived() -> Result {
        let head = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
        let whole = format!("{head}3\r\none\r\n0\r\n\r\n");
        assert_eq!(printed(whole.as_bytes()).await?, (true, b"one".to_vec()));
        let broken = format!("{head}3\r\none\r\n");
        assert_eq!(printed(broken.as_bytes()).await?, (false, b"one".to_vec()));
        Ok(())
    }
}
