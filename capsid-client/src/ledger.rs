use std::path::Path;

use capsid_core::len_u64;
use capsid_host::with_deadline;
use capsid_model::{RequestId, ledger::SnapshotRef};
use capsid_protocol::{
    entries,
    guest::{REQUEST_HEADER, SNAPSHOT_DIGEST_HEADER, SNAPSHOT_INDEX_HEADER},
};
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::{
    Method,
    body::{Bytes, Frame},
    header::{CONTENT_TYPE, HeaderMap, HeaderValue},
};
use tokio::{
    fs::File,
    io::{AsyncWrite, AsyncWriteExt},
};
use tokio_util::io::ReaderStream;

use crate::{
    Client, Error, Result,
    client::{EXPORT_STALL_TIMEOUT, LEDGER_SNAPSHOT_TIMEOUT, header_error},
    exchange,
};

const OCTET_STREAM: &str = "application/octet-stream";

// The snapshot a read named in its headers.
pub struct Snapshot {
    pub index: u64,

    pub digest: String,

    pub size_bytes: u64,
}

fn headers(request: RequestId, content_type: &'static str) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(
        REQUEST_HEADER,
        HeaderValue::from_str(&request.to_string()).map_err(header_error)?,
    );
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    Ok(headers)
}

impl Client {
    // A ledger write under a request ID, which makes sending it again safe;
    // `batch` holds the entries of an append.
    pub async fn ledger_write(
        &self,
        path: &str,
        request: RequestId,
        batch: &[Vec<u8>],
    ) -> Result<Vec<u8>> {
        let body = if batch.is_empty() {
            Vec::new()
        } else {
            entries::encode(batch)?
        };
        let headers = headers(request, entries::CONTENT_TYPE)?;
        Ok(self
            .send_buffered(Method::POST, path, Bytes::from(body), headers)
            .await?
            .bytes)
    }

    // Uploads the snapshot in `file`; its parts go to the sequencer as the
    // body arrives.
    pub async fn ledger_put_snapshot(
        &self,
        path: &str,
        request: RequestId,
        file: &Path,
    ) -> Result<SnapshotRef> {
        let file = File::open(file).await?;
        let length = file.metadata().await?.len();
        self.seek_leader().await?;
        let body = StreamBody::new(ReaderStream::new(file).map_ok(Frame::data)).boxed_unsync();
        let sent = self
            .send_with_headers(
                Method::PUT,
                path,
                body,
                length,
                headers(request, OCTET_STREAM)?,
            )
            .await;
        Ok(serde_json::from_slice(&sent.result?.bytes)?)
    }

    // Writes the snapshot at `path` to `destination` as it arrives.
    pub async fn ledger_get_snapshot(
        &self,
        path: &str,
        destination: &mut (impl AsyncWrite + Unpin),
    ) -> Result<Snapshot> {
        self.seek_leader().await?;
        let request = exchange::build(self.request(Method::GET, path), Full::new(Bytes::new()))?;
        let reply = with_deadline(LEDGER_SNAPSHOT_TIMEOUT, "ledger snapshot response", async {
            self.exchange(request).await
        })
        .await??;
        if !reply.status().is_success() {
            return Err(reply.rejection().await);
        }

        let header = |name: &str| {
            reply
                .response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
                .ok_or_else(|| Error::internal(format!("a ledger snapshot has no {name} header")))
        };
        let index = header(SNAPSHOT_INDEX_HEADER)?.parse().map_err(|error| {
            Error::internal("a ledger snapshot's index is not a number").with_source(error)
        })?;
        let digest = header(SNAPSHOT_DIGEST_HEADER)?;
        let mut size_bytes = 0;
        let mut body = reply.response.into_body();
        while let Some(frame) =
            with_deadline(EXPORT_STALL_TIMEOUT, "ledger snapshot body", body.frame()).await?
        {
            let frame = frame.map_err(|error| {
                Error::internal("ledger snapshot body failed").with_source(error)
            })?;
            if let Ok(data) = frame.into_data() {
                destination.write_all(&data).await?;
                size_bytes += len_u64(data.len());
            }
        }

        destination.flush().await?;
        Ok(Snapshot {
            index,
            digest,
            size_bytes,
        })
    }
}
