// Ledger calls over HTTP, as the guest API and the operator API both take
// them: the request's parts become a `Call` to the ledger's sequencer, and
// its answer becomes the response. Entries travel as frames
// (`capsid_protocol::entries`); snapshots stream in parts.

use std::{future::Future, pin::Pin, sync::Arc};

use axum::{
    Json,
    body::{Body, Bytes},
    http::{HeaderMap, HeaderValue, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};
use capsid_core::{Category, len_u64};
use capsid_error::{Error, Result};
use capsid_model::{
    LedgerId, RequestId,
    ledger::{
        Answer, Call, MAX_BATCH_ENTRIES, MAX_BATCH_KIB, MAX_PAGE_ENTRIES, MAX_WAIT_MS, PageHeader,
        SNAPSHOT_PART_BYTES, SnapshotRef, Writer,
    },
};
use capsid_protocol::{
    entries::{self, CONTENT_TYPE as ENTRIES},
    guest::{SNAPSHOT_DIGEST_HEADER, SNAPSHOT_INDEX_HEADER},
};
use futures_util::{StreamExt as _, stream};
use serde::{Deserialize, Serialize};

pub type Calling<'a> = Pin<Box<dyn Future<Output = Result<(Answer, Vec<Vec<u8>>)>> + Send + 'a>>;

// The way from a worker, or from the API, to the sequencer of a ledger.
pub trait LedgerCalls: Send + Sync + 'static {
    fn call(&self, ledger: LedgerId, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_>;
}

// The most an append's body holds: the entries and their frames' lengths.
pub const MAX_APPEND_BODY: usize = (MAX_BATCH_KIB as usize) * 1024 + MAX_BATCH_ENTRIES * 4;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppendQuery {
    pub expect_next: Option<u64>,

    pub epoch: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadQuery {
    pub from: Option<u64>,

    pub limit: Option<usize>,

    pub wait_ms: Option<u64>,

    #[serde(default)]
    pub follow: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TailQuery {
    #[serde(default)]
    pub linearizable: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimQuery {
    pub expect_next: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochQuery {
    pub epoch: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrimQuery {
    pub through: u64,

    pub epoch: Option<u64>,
}

// A write the sequencer refused for the ledger's state, with where it
// stands.
#[derive(Serialize)]
struct Refused {
    error: String,

    category: Category,

    next: u64,

    epoch: u64,
}

// One ledger, as a caller writing as `writer` reaches it.
#[derive(Clone)]
pub struct Ledger {
    pub calls: Arc<dyn LedgerCalls>,

    pub ledger: LedgerId,

    pub writer: Writer,
}

impl Ledger {
    async fn ask(&self, call: Call, bodies: Vec<Vec<u8>>) -> Result<(Answer, Vec<Vec<u8>>)> {
        self.calls.call(self.ledger, call, bodies).await
    }

    // A refused write's response: a conflict names the ledger's next index
    // and epoch.
    async fn refused(&self, error: Error) -> Response {
        if error.category() != Category::Conflict {
            return error.into_response();
        }

        match self
            .ask(
                Call::Tail {
                    linearizable: false,
                },
                Vec::new(),
            )
            .await
        {
            Ok((Answer::Tail(tail), _)) => (
                StatusCode::CONFLICT,
                Json(Refused {
                    error: error.to_string(),
                    category: Category::Conflict,
                    next: tail.next,
                    epoch: tail.epoch,
                }),
            )
                .into_response(),
            _ => error.into_response(),
        }
    }

    async fn write(&self, call: Call, bodies: Vec<Vec<u8>>) -> Response {
        match self.ask(call, bodies).await {
            Ok((answer, _)) => json(&answer),
            Err(error) => self.refused(error).await,
        }
    }

    pub async fn append(
        &self,
        request: RequestId,
        query: AppendQuery,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Response {
        let batch = match batch(headers, &body) {
            Ok(batch) => batch,
            Err(error) => return error.into_response(),
        };
        let call = Call::Append {
            writer: self.writer,
            request,
            epoch: query.epoch,
            expect_next: query.expect_next,
        };
        self.write(call, batch).await
    }

    pub async fn claim(&self, request: RequestId, query: ClaimQuery) -> Response {
        let call = Call::Claim {
            writer: self.writer,
            request,
            expect_next: query.expect_next,
        };
        self.write(call, Vec::new()).await
    }

    pub async fn release(&self, request: RequestId, query: EpochQuery) -> Response {
        let Some(epoch) = query.epoch else {
            return Error::invalid("a release names the epoch it holds").into_response();
        };
        let call = Call::Release {
            writer: self.writer,
            request,
            epoch,
        };
        self.write(call, Vec::new()).await
    }

    pub async fn trim(&self, request: RequestId, query: TrimQuery) -> Response {
        let call = Call::Trim {
            writer: self.writer,
            request,
            epoch: query.epoch,
            through: query.through,
        };
        self.write(call, Vec::new()).await
    }

    pub async fn tail(&self, query: TailQuery) -> Response {
        let call = Call::Tail {
            linearizable: query.linearizable,
        };
        match self.ask(call, Vec::new()).await {
            Ok((answer, _)) => json(&answer),
            Err(error) => error.into_response(),
        }
    }

    // A page of entries, or with `follow` one page after another until the
    // caller closes.
    pub async fn read(&self, query: ReadQuery) -> Response {
        let from = query.from.unwrap_or(1);
        let limit = query.limit.unwrap_or(MAX_PAGE_ENTRIES);
        if !query.follow {
            let wait_ms = query.wait_ms.unwrap_or(0).min(MAX_WAIT_MS);
            return match self.page(from, limit, wait_ms, false).await {
                Ok(encoded) => frames(encoded.0),
                Err(error) => error.into_response(),
            };
        }

        let ledger = self.clone();
        let pages = stream::unfold(Some(from), move |next| {
            let ledger = ledger.clone();
            async move {
                let from = next?;
                match ledger.page(from, limit, MAX_WAIT_MS, true).await {
                    Ok((encoded, next)) if encoded.is_empty() => Some((Ok(encoded), Some(next))),
                    Ok((encoded, next)) => Some((Ok(encoded), Some(next))),
                    Err(error) => Some((Err(error), None)),
                }
            }
        })
        .filter(|page| std::future::ready(!matches!(page, Ok(encoded) if encoded.is_empty())));
        let mut response = Response::new(Body::from_stream(pages));
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static(ENTRIES));
        response
    }

    // One page as frames, and where the next starts; nothing when a follow
    // found no new entries.
    async fn page(
        &self,
        from: u64,
        limit: usize,
        wait_ms: u64,
        follow: bool,
    ) -> Result<(Vec<u8>, u64)> {
        let call = Call::Read {
            from,
            limit,
            wait_ms,
        };
        let (answer, bodies) = self.ask(call, Vec::new()).await?;
        let Answer::Page(header) = answer else {
            return Err(Error::internal("a ledger read answered something else"));
        };
        let next = header.next;
        if follow && header.entries.is_empty() && header.snapshot.is_none() {
            return Ok((Vec::new(), next));
        }
        Ok((page(&header, &bodies)?, next))
    }

    // Takes a snapshot's bytes from `body` in parts, and answers once a
    // majority of the replicas hold it.
    pub async fn put_snapshot(
        &self,
        request: RequestId,
        index: u64,
        query: EpochQuery,
        body: Body,
    ) -> Response {
        match self.upload(request, index, query.epoch, body).await {
            Ok(snapshot) => Json(snapshot).into_response(),
            Err(error) => self.refused(error).await,
        }
    }

    async fn upload(
        &self,
        request: RequestId,
        index: u64,
        epoch: Option<u64>,
        body: Body,
    ) -> Result<SnapshotRef> {
        let part_bytes = usize::try_from(SNAPSHOT_PART_BYTES)?;
        let mut stream = body.into_data_stream();
        let mut part: Vec<u8> = Vec::new();
        let mut offset = 0;
        let mut ended = false;
        loop {
            while !ended && part.len() < part_bytes {
                match stream.next().await {
                    Some(chunk) => part.extend_from_slice(&chunk?),
                    None => ended = true,
                }
            }

            let rest = if part.len() > part_bytes {
                part.split_off(part_bytes)
            } else {
                Vec::new()
            };
            let last = ended && rest.is_empty();
            let size = len_u64(part.len());
            let call = Call::PutSnapshot {
                writer: self.writer,
                request,
                epoch,
                index,
                offset,
                last,
            };
            let (answer, _) = self
                .ask(call, vec![std::mem::replace(&mut part, rest)])
                .await?;
            match answer {
                Answer::Snapshot(snapshot) => return Ok(snapshot),
                Answer::Part { offset: taken } if !last && taken == offset + size => {
                    offset = taken;
                }
                _ => return Err(Error::internal("a snapshot part answered something else")),
            }
        }
    }

    // The bytes of the snapshot at `index`, or the latest, as they stream
    // from the sequencer in parts.
    pub async fn get_snapshot(&self, index: Option<u64>) -> Response {
        let first = self
            .ask(Call::GetSnapshot { index, offset: 0 }, Vec::new())
            .await;
        let (snapshot, data) = match first {
            Ok((Answer::SnapshotPart { snapshot, .. }, mut bodies)) if bodies.len() == 1 => {
                (snapshot, bodies.remove(0))
            }
            Ok(_) => {
                return Error::internal("a snapshot read answered something else").into_response();
            }
            Err(error) => return error.into_response(),
        };
        let (size, at) = (snapshot.size_bytes, snapshot.index);
        let ledger = self.clone();
        let rest = stream::unfold(len_u64(data.len()), move |offset| {
            let ledger = ledger.clone();
            async move {
                if offset >= size {
                    return None;
                }

                let call = Call::GetSnapshot {
                    index: Some(at),
                    offset,
                };
                match ledger.ask(call, Vec::new()).await {
                    Ok((_, mut bodies)) if bodies.len() == 1 && !bodies[0].is_empty() => {
                        let data = bodies.remove(0);
                        let next = offset + len_u64(data.len());
                        Some((Ok::<_, Error>(data), next))
                    }
                    Ok(_) => Some((Err(Error::internal("a snapshot part was empty")), size)),
                    Err(error) => Some((Err(error), size)),
                }
            }
        });
        let body = stream::once(std::future::ready(Ok::<_, Error>(data))).chain(rest);
        let mut response = Response::new(Body::from_stream(body));
        let headers = response.headers_mut();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        if let Ok(value) = HeaderValue::from_str(&snapshot.index.to_string()) {
            headers.insert(SNAPSHOT_INDEX_HEADER, value);
        }

        if let Ok(value) = HeaderValue::from_str(&snapshot.digest) {
            headers.insert(SNAPSHOT_DIGEST_HEADER, value);
        }
        response
    }
}

fn json(answer: &Answer) -> Response {
    match answer {
        Answer::Appended(appended) => Json(appended).into_response(),
        Answer::Claimed(claimed) => Json(claimed).into_response(),
        Answer::Tail(tail) => Json(tail).into_response(),
        Answer::Trimmed(trimmed) => Json(trimmed).into_response(),
        Answer::Snapshot(snapshot) => Json(snapshot).into_response(),
        Answer::Page(_) | Answer::Part { .. } | Answer::SnapshotPart { .. } => {
            Error::internal("a ledger call answered something else").into_response()
        }
    }
}

fn frames(encoded: Vec<u8>) -> Response {
    let mut response = Response::new(Body::from(encoded));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(ENTRIES));
    response
}

// A page as frames: its header as JSON, then each entry's bytes.
pub fn page(header: &PageHeader, bodies: &[Vec<u8>]) -> Result<Vec<u8>> {
    let mut frames = Vec::with_capacity(bodies.len() + 1);
    frames.push(serde_json::to_vec(header)?);
    frames.extend(bodies.iter().cloned());
    Ok(entries::encode(&frames)?)
}

// The entries of an append: frames, or with any other content type the
// whole body as one entry.
pub fn batch(headers: &HeaderMap, body: &[u8]) -> Result<Vec<Vec<u8>>> {
    let framed = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with(ENTRIES));
    if !framed {
        return Ok(vec![body.to_vec()]);
    }

    let batch = entries::decode(body, MAX_BATCH_ENTRIES, u64::from(MAX_BATCH_KIB) * 1024)?;
    if batch.is_empty() {
        return Err(Error::invalid("an append holds at least one entry"));
    }
    Ok(batch)
}

// A snapshot's index in a path: a number, or `latest`.
pub fn snapshot_index(index: &str) -> Result<Option<u64>> {
    if index == "latest" {
        return Ok(None);
    }

    index.parse().map(Some).map_err(|error| {
        Error::invalid("a snapshot's index is a number or latest").with_source(error)
    })
}
