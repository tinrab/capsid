use std::{num::NonZeroU16, sync::Mutex, time::Duration};

use capsid_client::{Attachment, Client};
use capsid_core::{
    sync::lock,
    units::{MIB, bytes_usize},
};
use capsid_model::InstanceId;
use http::{HeaderMap, Request, StatusCode, header::HOST};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{body::Bytes, client::conn::http1, header::HeaderValue};
use hyper_util::rt::TokioIo;
use tokio::time::{self, Instant};

use crate::error::{Error, Result};

// What the requests call the database.
const HOST_NAME: &str = "database";

const MAX_ANSWER_BYTES: usize = bytes_usize(16 * MIB);

// Where a replica answers its clients: a port of its instance.
pub(crate) struct Address {
    client: Client,

    instance: Mutex<InstanceId>,

    port: NonZeroU16,
}

impl Address {
    pub(crate) fn new(client: Client, instance: InstanceId, port: NonZeroU16) -> Self {
        Self {
            client,
            instance: Mutex::new(instance),
            port,
        }
    }

    // Another instance took the replica's place.
    pub(crate) fn lead_to(&self, instance: InstanceId) {
        *lock(&self.instance) = instance;
    }

    async fn connect(&self) -> Result<Attachment> {
        let instance = *lock(&self.instance);
        Ok(self.client.attach_tcp(instance, self.port).await?)
    }
}

pub(crate) struct Answered {
    pub(crate) status: StatusCode,

    pub(crate) headers: HeaderMap,

    pub(crate) body: Bytes,
}

pub(crate) enum Unanswered {
    // No connection came about, so nobody saw the request.
    Unsent(Error),

    Unknown(Error),
}

// Sends one request on a connection of its own, and reads the whole answer.
pub(crate) async fn send(
    address: &Address,
    request: Request<Full<Bytes>>,
    timeout: Duration,
) -> Result<Answered, Unanswered> {
    let end = Instant::now() + timeout;
    let stream = match time::timeout_at(end, address.connect()).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => return Err(Unanswered::Unsent(error)),
        Err(_) => {
            return Err(Unanswered::Unsent(Error::timed_out(
                "no connection came about in time",
            )));
        }
    };
    match time::timeout_at(end, exchange(stream, request)).await {
        Ok(answered) => answered.map_err(Unanswered::Unknown),
        Err(_) => Err(Unanswered::Unknown(Error::timed_out(
            "no answer came in time",
        ))),
    }
}

async fn exchange(stream: Attachment, mut request: Request<Full<Bytes>>) -> Result<Answered> {
    request
        .headers_mut()
        .insert(HOST, HeaderValue::from_static(HOST_NAME));
    let failed = |error| Error::internal("the connection failed").with_source(error);
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(failed)?;
    let answering = async {
        let response = sender.send_request(request).await.map_err(failed)?;
        let (parts, body) = response.into_parts();
        let body = Limited::new(body, MAX_ANSWER_BYTES)
            .collect()
            .await
            .map_err(|error| Error::internal("the answer broke off").with_source(error))?
            .to_bytes();
        Ok(Answered {
            status: parts.status,
            headers: parts.headers,
            body,
        })
    };
    // The connection moves the bytes, and is over once the answer is read.
    tokio::pin!(answering);
    tokio::select! {
        biased;
        answered = &mut answering => answered,
        driven = connection => match driven {
            Ok(()) => answering.await,
            Err(error) => Err(failed(error)),
        },
    }
}
