// Ledger calls over HTTP, as the guest API and the operator API both take
// them: the request's parts become a `Call` to a shard's sequencer, and
// its answer becomes the response. The body of an append is its entry, a page
// of a read is frames (`capsid_protocol::entries`), and snapshots stream in
// parts. A failed write always says whether it may have been done.

use std::{
    future::{self, Future},
    mem,
    pin::Pin,
    sync::Arc,
};

use axum::{
    Json,
    body::Body,
    http::{HeaderMap, HeaderValue, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};
use capsid_core::{
    OCTET_STREAM, len_u64,
    units::{KIB, MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net::{read_body, request_id};
use capsid_ledger_storage::{Ledgers, write_failure};
use capsid_model::{
    LedgerId,
    ledger::{
        Answer, Append, AppendOutcome, Call, MAX_ENTRY_KIB, MAX_PAGE_ENTRIES, MAX_WAIT_MS,
        SNAPSHOT_OBJECTS_TYPE, SNAPSHOT_PART_BYTES, SnapshotObject, WriteFailure, Writer,
    },
};
use capsid_protocol::{
    entries,
    guest::{SNAPSHOT_DIGEST_HEADER, SNAPSHOT_INDEX_HEADER},
};
use futures_util::{StreamExt as _, stream};
use serde::Deserialize;

pub type Calling<'a> = Pin<Box<dyn Future<Output = Result<(Answer, Vec<Vec<u8>>)>> + Send + 'a>>;

// The way from a worker, or from the API, to the sequencer of a ledger's shard.
pub trait LedgerCalls: Send + Sync + 'static {
    fn call(&self, ledger: LedgerId, shard: u32, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_>;
}

impl LedgerCalls for Ledgers {
    fn call(&self, ledger: LedgerId, shard: u32, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_> {
        Box::pin(self.send(ledger, shard, call, bodies))
    }
}

pub(crate) const MAX_ENTRY_BYTES: usize = bytes_usize(MAX_ENTRY_KIB as u64 * KIB);

// The most a snapshot of objects holds: its JSON list.
const MAX_OBJECTS_BODY: usize = bytes_usize(4 * MIB);

// More than the holder of a claim may say of itself.
const MAX_CLAIM_BODY: usize = bytes_usize(4 * KIB);

const PART_BYTES: usize = bytes_usize(SNAPSHOT_PART_BYTES);

// Who an unexpected reply comes from.
pub(crate) const SEQUENCER: &str = "the shard's sequencer";

// A snapshot's body, and the bucket objects it names when its content type
// says it is a list of them, which the caller keeps before the snapshot goes
// to the sequencer.
pub async fn snapshot_objects(
    headers: &HeaderMap,
    body: Body,
) -> Result<(Body, Option<Vec<SnapshotObject>>)> {
    let objects = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim() == SNAPSHOT_OBJECTS_TYPE);
    if !objects {
        return Ok((body, None));
    }

    let bytes = read_body(body, MAX_OBJECTS_BODY, "a snapshot of objects").await?;
    let list = SnapshotObject::parse_list(&bytes)?;
    Ok((Body::from(bytes), Some(list)))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardQuery {
    #[serde(default)]
    pub shard: u32,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppendQuery {
    #[serde(default)]
    pub shard: u32,

    pub expect_next: Option<u64>,

    pub epoch: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadQuery {
    #[serde(default)]
    pub shard: u32,

    pub from: Option<u64>,

    pub limit: Option<usize>,

    pub wait_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimQuery {
    #[serde(default)]
    pub shard: u32,

    pub expect_next: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochQuery {
    #[serde(default)]
    pub shard: u32,

    pub epoch: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EndQuery {
    #[serde(default)]
    pub shard: u32,

    pub epoch: u64,

    pub expect_next: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrimQuery {
    #[serde(default)]
    pub shard: u32,

    pub through: u64,

    pub epoch: Option<u64>,
}

// A write's response when it failed, on the way to the sequencer or there.
pub struct Unwritten(Box<WriteFailure>);

impl From<Error> for Unwritten {
    fn from(error: Error) -> Self {
        Self(write_failure(&error))
    }
}

impl From<capsid_host::Error> for Unwritten {
    fn from(error: capsid_host::Error) -> Self {
        Error::from(error).into()
    }
}

impl IntoResponse for Unwritten {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.0.failure.status());
        (
            status.unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            Json(self.0),
        )
            .into_response()
    }
}

// One ledger, as a caller writing as `writer` reaches it.
#[derive(Clone)]
pub struct Ledger {
    pub calls: Arc<dyn LedgerCalls>,

    pub ledger: LedgerId,

    pub writer: Writer,
}

impl Ledger {
    async fn ask(
        &self,
        shard: u32,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        self.calls.call(self.ledger, shard, call, bodies).await
    }

    async fn write(
        &self,
        shard: u32,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<Answer, Unwritten> {
        match self.ask(shard, call, bodies).await? {
            (Answer::Failed(failure), _) => Err(Unwritten(failure)),
            (answer, _) => Ok(answer),
        }
    }

    pub async fn append(
        &self,
        query: AppendQuery,
        headers: &HeaderMap,
        body: Body,
    ) -> Result<Response, Unwritten> {
        let append = Append {
            request_id: request_id(headers)?,
            epoch: query.epoch,
            expect_next: query.expect_next,
        };
        let call = Call::Append {
            writer: self.writer,
            appends: vec![append],
        };
        let entry = read_body(body, MAX_ENTRY_BYTES, "an entry")
            .await
            .map_err(|error| Error::invalid("the entry can't be read").with_source(error))?;
        let answer = self.write(query.shard, call, vec![entry.into()]).await?;
        let Answer::Appended { mut outcomes } = answer else {
            return Err(Error::unexpected_reply(SEQUENCER).into());
        };
        match outcomes.pop() {
            Some(AppendOutcome::Appended(appended)) => Ok(Json(appended).into_response()),
            Some(AppendOutcome::Failed(failure)) => Err(Unwritten(failure)),
            Some(AppendOutcome::Skipped { .. }) | None => {
                Err(Error::unexpected_reply(SEQUENCER).into())
            }
        }
    }

    pub async fn claim(
        &self,
        query: ClaimQuery,
        headers: &HeaderMap,
        body: Body,
    ) -> Result<Response, Unwritten> {
        let call = Call::Claim {
            writer: self.writer,
            request_id: request_id(headers)?,
            expect_next: query.expect_next,
        };
        let data = read_body(body, MAX_CLAIM_BODY, "a claim").await?;
        Ok(json(
            &self.write(query.shard, call, vec![data.into()]).await?,
        ))
    }

    pub async fn release(
        &self,
        query: EpochQuery,
        headers: &HeaderMap,
    ) -> Result<Response, Unwritten> {
        let call = Call::Release {
            writer: self.writer,
            request_id: request_id(headers)?,
            epoch: query
                .epoch
                .ok_or_else(|| Error::invalid("a release names the epoch it holds"))?,
        };
        Ok(json(&self.write(query.shard, call, Vec::new()).await?))
    }

    pub(crate) async fn end(
        &self,
        query: EndQuery,
        headers: &HeaderMap,
        successors: Vec<u32>,
    ) -> Result<Response, Unwritten> {
        let call = Call::End {
            writer: self.writer,
            request_id: request_id(headers)?,
            epoch: query.epoch,
            expect_next: query.expect_next,
            successors,
        };
        Ok(json(&self.write(query.shard, call, Vec::new()).await?))
    }

    pub async fn trim(&self, query: TrimQuery) -> Result<Response, Unwritten> {
        let call = Call::Trim {
            writer: self.writer,
            epoch: query.epoch,
            through: query.through,
        };
        Ok(json(&self.write(query.shard, call, Vec::new()).await?))
    }

    pub async fn tail(&self, query: ShardQuery) -> Result<Response> {
        let (answer, _) = self.ask(query.shard, Call::Tail, Vec::new()).await?;
        Ok(json(&answer))
    }

    pub async fn read(&self, query: ReadQuery) -> Result<Response> {
        let call = Call::Read {
            from: query.from.unwrap_or(1),
            limit: query.limit.unwrap_or(MAX_PAGE_ENTRIES),
            wait_ms: query.wait_ms.unwrap_or(0).min(MAX_WAIT_MS),
        };
        let (Answer::Page(header), bodies) = self.ask(query.shard, call, Vec::new()).await? else {
            return Err(Error::unexpected_reply(SEQUENCER));
        };
        let page = entries::encode_message(&header, &bodies)?;
        let mut response = Response::new(Body::from(page));
        response.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static(entries::CONTENT_TYPE),
        );
        Ok(response)
    }

    // Takes a snapshot's bytes from `body` in parts, and answers once a
    // majority of the replicas hold it. `objects` marks a list of bucket
    // objects, which the caller kept.
    pub async fn put_snapshot(
        &self,
        index: u64,
        query: EpochQuery,
        objects: bool,
        headers: &HeaderMap,
        body: Body,
    ) -> Result<Response, Unwritten> {
        let request_id = request_id(headers)?;
        let mut stream = body.into_data_stream();
        let mut part: Vec<u8> = Vec::new();
        let mut offset = 0;
        let mut ended = false;
        loop {
            while !ended && part.len() < PART_BYTES {
                match stream.next().await {
                    Some(chunk) => part.extend_from_slice(&chunk.map_err(Error::from)?),
                    None => ended = true,
                }
            }

            let rest = if part.len() > PART_BYTES {
                part.split_off(PART_BYTES)
            } else {
                Vec::new()
            };
            let last = ended && rest.is_empty();
            let size = len_u64(part.len());
            let call = Call::PutSnapshot {
                writer: self.writer,
                request_id,
                epoch: query.epoch,
                index,
                offset,
                last,
                objects,
            };
            match self
                .write(query.shard, call, vec![mem::replace(&mut part, rest)])
                .await?
            {
                Answer::Snapshot(snapshot) => return Ok(Json(snapshot).into_response()),
                Answer::Part { offset: taken } if !last && taken == offset + size => {
                    offset = taken;
                }
                _ => return Err(Error::unexpected_reply(SEQUENCER).into()),
            }
        }
    }

    // The snapshots the shard keeps, oldest first.
    pub async fn snapshots(&self, query: ShardQuery) -> Result<Response> {
        let (answer, _) = self.ask(query.shard, Call::Snapshots, Vec::new()).await?;
        Ok(json(&answer))
    }

    // The bytes of the snapshot at `index`, or the latest, as they stream
    // from the sequencer in parts.
    pub async fn get_snapshot(&self, query: ShardQuery, index: Option<u64>) -> Result<Response> {
        let shard = query.shard;
        let first = self
            .ask(shard, Call::GetSnapshot { index, offset: 0 }, Vec::new())
            .await?;
        let (snapshot, data) = match first {
            (Answer::SnapshotPart { snapshot, .. }, mut bodies) if bodies.len() == 1 => {
                (snapshot, bodies.remove(0))
            }
            _ => return Err(Error::unexpected_reply(SEQUENCER)),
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
                match ledger.ask(shard, call, Vec::new()).await {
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
        let body = stream::once(future::ready(Ok::<_, Error>(data))).chain(rest);
        let mut response = Response::new(Body::from_stream(body));
        let headers = response.headers_mut();
        let kind = if snapshot.objects {
            SNAPSHOT_OBJECTS_TYPE
        } else {
            OCTET_STREAM
        };
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(kind));
        headers.insert(SNAPSHOT_INDEX_HEADER, HeaderValue::from(snapshot.index));

        if let Ok(value) = HeaderValue::from_str(&snapshot.digest.to_string()) {
            headers.insert(SNAPSHOT_DIGEST_HEADER, value);
        }
        Ok(response)
    }
}

fn json(answer: &Answer) -> Response {
    match answer {
        Answer::Claimed(claimed) => Json(claimed).into_response(),
        Answer::Tail(tail) => Json(tail).into_response(),
        Answer::Trimmed(trimmed) => Json(trimmed).into_response(),
        Answer::Snapshot(snapshot) => Json(snapshot).into_response(),
        Answer::Snapshots { snapshots } => Json(snapshots).into_response(),
        Answer::Appended { .. }
        | Answer::Failed(_)
        | Answer::Imported { .. }
        | Answer::Page(_)
        | Answer::Part { .. }
        | Answer::SnapshotPart { .. } => Error::unexpected_reply(SEQUENCER).into_response(),
    }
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
