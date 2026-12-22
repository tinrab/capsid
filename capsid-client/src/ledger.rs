use std::path::Path;

use capsid_model::{
    RequestId,
    ledger::{SNAPSHOT_OBJECTS_TYPE, SnapshotRef},
};
use capsid_protocol::{
    ContentDigest, entries,
    guest::{REQUEST_HEADER, SNAPSHOT_DIGEST_HEADER, SNAPSHOT_INDEX_HEADER},
};
use hyper::{
    Method,
    header::{CONTENT_TYPE, HeaderMap, HeaderValue},
};
use serde::Serialize;
use tokio::{fs::File, io::AsyncWrite};

use crate::{
    Client, Error, Result,
    call::{Call, LEDGER_SNAPSHOT_TIMEOUT},
    client::header_error,
};

const OCTET_STREAM: &str = "application/octet-stream";

// The snapshot a read named in its headers.
#[derive(Debug, Serialize)]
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
        let body = entries::encode(batch)?;
        let headers = headers(request, entries::CONTENT_TYPE)?;
        Ok(self
            .send_buffered(&Call::new(Method::POST, path).with_headers(headers), body)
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
        objects: bool,
    ) -> Result<SnapshotRef> {
        let file = File::open(file).await?;
        let length = file.metadata().await?.len();
        let content_type = if objects {
            SNAPSHOT_OBJECTS_TYPE
        } else {
            OCTET_STREAM
        };
        let call = Call::new(Method::PUT, path).with_headers(headers(request, content_type)?);
        self.send_file(&call, file, length).await?.json()
    }

    // Writes the snapshot at `path` to `destination` as it arrives, and checks
    // it against its digest at the end.
    pub async fn ledger_get_snapshot(
        &self,
        path: &str,
        destination: &mut (impl AsyncWrite + Unpin),
    ) -> Result<Snapshot> {
        let reply = self
            .open(
                path,
                HeaderMap::new(),
                LEDGER_SNAPSHOT_TIMEOUT,
                "ledger snapshot",
            )
            .await?;
        let index = reply.parsed(SNAPSHOT_INDEX_HEADER)?;
        let digest: ContentDigest = reply.parsed(SNAPSHOT_DIGEST_HEADER)?;
        let copied = reply.copy_to("ledger snapshot", destination).await?;
        if copied.digest() != digest {
            return Err(Error::conflict(
                "the ledger snapshot differs from its digest",
            ));
        }
        Ok(Snapshot {
            index,
            digest: digest.to_string(),
            size_bytes: copied.length(),
        })
    }
}
