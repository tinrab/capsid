use std::time::Duration;

use capsid_core::Category;
use capsid_protocol::{
    DurableClassId,
    durable::{Acknowledged, Commit, ObjectQuery, SEQUENCE_HEADER, object_path},
    guest::{LOOPBACK, PATH_PREFIX, STORAGE_COMMITS_PATH},
};
use reqwest::StatusCode;
use serde::{Serialize, de::DeserializeOwned};
use tokio::runtime::Handle;

use crate::{
    error::{Error, Result},
    storage::{CommitError, Committer, Pending, Stored},
};

const GUEST_TIMEOUT: Duration = Duration::from_secs(30);

// The guest API on the agent's loopback listener.
pub(crate) struct Guest {
    client: reqwest::Client,

    base: String,

    // The runtime whose event loop the client's connections live on; the
    // executors' storage requests run there.
    runtime: Handle,
}

impl Guest {
    pub(crate) fn create(runtime: Handle) -> Result<Self> {
        Ok(Self {
            // Plain HTTP on loopback; no roots, so a bare image without a CA
            // bundle still builds the client.
            client: reqwest::Client::builder()
                .no_proxy()
                .tls_certs_only([])
                .timeout(GUEST_TIMEOUT)
                .build()?,
            base: format!("http://{LOOPBACK}{PATH_PREFIX}"),
            runtime,
        })
    }

    pub(crate) async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let response = self
            .client
            .get(format!("{}{path}", self.base))
            .send()
            .await?;
        decode(response).await
    }

    pub(crate) async fn post<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let response = self
            .client
            .post(format!("{}{path}", self.base))
            .json(body)
            .send()
            .await?;
        decode(response).await
    }

    pub(crate) async fn send<B: Serialize>(&self, path: &str, body: &B) -> Result<()> {
        let response = self
            .client
            .post(format!("{}{path}", self.base))
            .json(body)
            .send()
            .await?;
        accepted(response).await?;
        Ok(())
    }
}

async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<T> {
    Ok(accepted(response).await?.json().await?)
}

async fn accepted(response: reqwest::Response) -> Result<reqwest::Response> {
    let status = response.status();
    if !status.is_success() {
        let message = response.text().await.unwrap_or_default();
        return Err(Error::failure(
            Category::from_status(status.as_u16()),
            format!("guest API answered {status}: {message}"),
        ));
    }
    Ok(response)
}

async fn send_commit(
    client: reqwest::Client,
    url: String,
    body: Vec<u8>,
) -> Result<u64, CommitError> {
    let response = client
        .post(url)
        .header("content-type", "application/octet-stream")
        .body(body)
        .send()
        .await
        .map_err(|error| CommitError::Failed(error.into()))?;
    if response.status() == StatusCode::CONFLICT {
        let message = response.text().await.unwrap_or_default();
        return Err(CommitError::Refused(message.trim().to_owned()));
    }

    let acknowledged: Acknowledged = decode(response).await.map_err(CommitError::Failed)?;
    Ok(acknowledged.sequence)
}

async fn read_object(client: reqwest::Client, url: String) -> Result<Option<Stored>, CommitError> {
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|error| CommitError::Failed(error.into()))?;
    if response.status() == StatusCode::NOT_FOUND {
        return Ok(None);
    }

    let response = accepted(response).await.map_err(CommitError::Failed)?;
    let sequence = response
        .headers()
        .get(SEQUENCE_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| {
            CommitError::Failed(Error::invalid(format!(
                "the guest API sent a database without {SEQUENCE_HEADER}"
            )))
        })?;
    let data = response
        .bytes()
        .await
        .map_err(|error| CommitError::Failed(error.into()))?;
    Ok(Some(Stored {
        data: data.to_vec(),
        sequence,
    }))
}

impl Committer for Guest {
    fn commit(&self, commit: Commit) -> Pending<Result<u64, CommitError>> {
        let encoded = commit.encode();
        let client = self.client.clone();
        let url = format!("{}{STORAGE_COMMITS_PATH}", self.base);
        let runtime = self.runtime.clone();
        Box::pin(async move {
            let body = encoded.map_err(|error| CommitError::Failed(error.into()))?;
            runtime
                .spawn(send_commit(client, url, body))
                .await
                .map_err(|error| CommitError::Failed(error.into()))?
        })
    }

    fn load(
        &self,
        class: DurableClassId,
        key: &str,
        query: ObjectQuery,
    ) -> Pending<Result<Option<Stored>, CommitError>> {
        let client = self.client.clone();
        let url = format!("{}{}", self.base, object_path(class, key, query));
        let runtime = self.runtime.clone();
        Box::pin(async move {
            runtime
                .spawn(read_object(client, url))
                .await
                .map_err(|error| CommitError::Failed(error.into()))?
        })
    }
}
