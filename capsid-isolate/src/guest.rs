use std::{net::SocketAddr, sync::Arc, time::Duration};

use capsid_core::Category;
use capsid_model::{
    durable::{FAILURE_HEADER, HEADER_PREFIX as DURABLE_HEADER_PREFIX, SHARD_WAIT},
    script::{MAX_WALL_MS, SCRIPT_HEADER},
};
use capsid_protocol::{
    DurableClassId,
    durable::{Acknowledged, Commit, ObjectQuery, SEQUENCE_HEADER, object_path},
    guest::{DURABLES_PATH, HANGUP_HEADER, MAX_CONNECTIONS, PATH_PREFIX, STORAGE_COMMITS_PATH},
};
use reqwest::{
    Method, StatusCode,
    header::{CONTENT_TYPE, HOST},
};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    runtime::Handle,
    sync::{OwnedSemaphorePermit, Semaphore},
    time,
};
use url::Url;

use crate::{
    body::Body,
    error::{Error, Result},
    invocation::{Failure, HttpRequest, HttpResponse, failure},
    storage::{CommitError, Committer, Pending, Stored},
};

// The connections to the guest API that scripts' requests share, out of those
// the gateway gives a script host; the rest are left for the host's own, such
// as commits, whose failure resets a durable.
const SCRIPT_CONNECTIONS: usize = MAX_CONNECTIONS - 32;

const GUEST_TIMEOUT: Duration = Duration::from_secs(30);

// A call to an object on another host takes as long as the longest request
// may, after waiting for a shard that moves.
const DURABLE_TIMEOUT: Duration = Duration::from_millis(MAX_WALL_MS).saturating_add(SHARD_WAIT);

// Where the guest API is, and the places of scripts' requests to it.
#[derive(Clone)]
pub(crate) struct Api {
    pub(crate) address: SocketAddr,

    pub(crate) places: Arc<Semaphore>,
}

impl Api {
    pub(crate) fn new(address: SocketAddr) -> Self {
        Self {
            address,
            places: Arc::new(Semaphore::new(SCRIPT_CONNECTIONS)),
        }
    }
}

// Waits for one of `places`, which a request keeps until its response's body
// is gone. They are never closed.
pub(crate) async fn place(places: Arc<Semaphore>) -> Option<OwnedSemaphorePermit> {
    places.acquire_owned().await.ok()
}

// The guest API on the agent's loopback listener.
pub(crate) struct Guest {
    client: reqwest::Client,

    // The client of calls to objects, whose responses take as long as their
    // callers read them.
    calls: reqwest::Client,

    places: Arc<Semaphore>,

    base: String,

    // The runtime whose event loop the client's connections live on; the
    // executors' storage requests run there.
    runtime: Handle,
}

impl Guest {
    pub(crate) fn create(api: Api, runtime: Handle) -> Result<Self> {
        // Plain HTTP on loopback; no roots, so a bare image without a CA
        // bundle still builds the client.
        let builder = || reqwest::Client::builder().no_proxy().tls_certs_only([]);
        Ok(Self {
            client: builder().timeout(GUEST_TIMEOUT).build()?,
            calls: builder().build()?,
            places: api.places,
            base: format!("http://{}{PATH_PREFIX}", api.address),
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

    // A read that acts as `script`, which the gateway checks it against.
    pub(crate) async fn get_as<T: DeserializeOwned>(&self, path: &str, script: &str) -> Result<T> {
        let response = self
            .client
            .get(format!("{}{path}", self.base))
            .header(SCRIPT_HEADER, script)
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

    // A request that acts as `script`, which the gateway checks it against.
    pub(crate) async fn post_as<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        script: &str,
        body: &B,
    ) -> Result<T> {
        let response = self
            .client
            .post(format!("{}{path}", self.base))
            .header(SCRIPT_HEADER, script)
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

    // Sends a request through the worker to the object `key` of `class`,
    // whose shard another host owns. A response that Capsid gave instead of
    // the object is a failure, as it is for an object on this host.
    pub(crate) async fn durable(
        &self,
        class: DurableClassId,
        key: &str,
        request: HttpRequest,
    ) -> Result<HttpResponse, Failure> {
        let unsent = |reason: String| failure(StatusCode::BAD_GATEWAY, reason);
        let url = Url::parse(&request.url)
            .map_err(|error| failure(StatusCode::BAD_REQUEST, format!("invalid URL: {error}")))?;
        let path = match url.query() {
            Some(query) => format!("{}?{query}", url.path()),
            None => url.path().to_owned(),
        };
        let method = Method::from_bytes(request.method.as_bytes()).map_err(|error| {
            failure(StatusCode::BAD_REQUEST, format!("invalid method: {error}"))
        })?;
        let body = request
            .body
            .collect()
            .await
            .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
        let place = place(Arc::clone(&self.places)).await;
        let mut builder = self
            .calls
            .request(
                method,
                format!("{}{DURABLES_PATH}/{class}/{key}{path}", self.base),
            )
            .header(HANGUP_HEADER, "1")
            .body(body);
        for (name, value) in &request.headers {
            if !name.eq_ignore_ascii_case(HOST.as_str()) {
                builder = builder.header(name, value);
            }
        }

        // The object sees the URL its caller wrote, as it would on this host.
        if let Some(host) = url.host_str() {
            let authority = match url.port() {
                Some(port) => format!("{host}:{port}"),
                None => host.to_owned(),
            };
            builder = builder.header(HOST, authority);
        }

        let response = time::timeout(DURABLE_TIMEOUT, builder.send())
            .await
            .map_err(|_| {
                failure(
                    StatusCode::GATEWAY_TIMEOUT,
                    format!("durable {class}/{key} did not respond in time"),
                )
            })?
            .map_err(|error| unsent(format!("the worker did not pass the call on: {error}")))?;
        let status = response.status().as_u16();
        let failed = response.headers().contains_key(FAILURE_HEADER);
        let headers = response
            .headers()
            .iter()
            .filter(|(name, _)| !name.as_str().starts_with(DURABLE_HEADER_PREFIX))
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect();
        if failed {
            let body = response
                .bytes()
                .await
                .map_err(|error| unsent(format!("the durable's response broke off: {error}")))?;
            let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            return Err(failure(
                status,
                String::from_utf8_lossy(&body).trim().to_owned(),
            ));
        }

        Ok(HttpResponse {
            status,
            headers,
            body: Body::fetched(response).holding(place),
        })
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
        .header(CONTENT_TYPE, "application/octet-stream")
        .body(body)
        .send()
        .await
        .map_err(|error| CommitError::Failed(error.into()))?;
    if response.status() == StatusCode::CONFLICT {
        let message = response.text().await.unwrap_or_default();
        return Err(CommitError::Refused(message.trim().to_owned()));
    }

    if response.status() == StatusCode::INSUFFICIENT_STORAGE {
        let message = response.text().await.unwrap_or_default();
        return Err(CommitError::Full(message.trim().to_owned()));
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
