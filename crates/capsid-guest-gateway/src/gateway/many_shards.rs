// Requests of a sandbox for many shards of a ledger at once. Entries travel as
// frames after a JSON head (`capsid_protocol::entries`), as they do for one shard,
// or in the lines of JSON that people and agents ask for.

use std::{collections::BTreeMap, sync::Arc};

use axum::{
    Json,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{
        HeaderMap, HeaderValue,
        header::{ACCEPT, CONTENT_TYPE},
    },
    response::Response,
};
use capsid_core::{
    encoding, len_u64, range,
    units::{KIB, MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net::read_body;
use capsid_ledger_storage::write_failure;
use capsid_model::{
    RequestId, Valid,
    ledger::{
        Access, Answer, Append, AppendOutcome, AppendTo, Call, MAX_PAGE_BYTES, MAX_PAGE_ENTRIES,
        ReadOutcome, ReadRequest, ShardAppend, ShardRead, ShardTail, TailRequest,
    },
};
use capsid_protocol::entries;
use futures_util::{StreamExt as _, stream};
use serde_json::Value;

use crate::{
    gateway::{Context, ledgers::ledger, request::json_body},
    ledgers::{Ledger, SEQUENCER, Unwritten},
};

const LINES: &str = "application/x-ndjson";

// The numbers of as many shards as one request may name, with room to spare.
const MAX_SHARDS_BODY: usize = bytes_usize(128 * KIB);

// Twice as many bytes as one request appends, which leaves room for base64.
const MAX_APPENDS_BODY: usize = bytes_usize(8 * MIB);

// Shards that one request appends to at once.
const SHARDS_AT_ONCE: usize = 64;

fn is_lines(value: Option<&HeaderValue>) -> bool {
    value
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains(LINES))
}

fn respond(kind: &'static str, body: Body) -> Response {
    let mut response = Response::new(body);
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(kind));
    response
}

fn line(value: &impl serde::Serialize) -> Result<Vec<u8>> {
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    Ok(line)
}

pub(crate) async fn read(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Read).await?.ledger;
    let request: ReadRequest = json_body(body, MAX_SHARDS_BODY, "invalid read of shards").await?;
    let request = Valid::create(request)?;
    let (shards, bodies) = context.gateway.ledgers.read(ledger, &request).await?;
    if is_lines(headers.get(ACCEPT)) {
        return Ok(respond(LINES, Body::from(read_lines(shards, bodies)?)));
    }

    let message = entries::encode_message(&shards, &bodies)?;
    Ok(respond(entries::CONTENT_TYPE, Body::from(message)))
}

// A line for each shard, whose entries hold their bytes: as `data` if they are
// text, else as `data_base64`.
fn read_lines(shards: Vec<ShardRead>, bodies: Vec<Vec<u8>>) -> Result<Vec<u8>> {
    let mut bodies = bodies.into_iter();
    let mut lines = Vec::new();
    for shard in shards {
        let count = match &shard.outcome {
            ReadOutcome::Page(page) => page.entries.len(),
            ReadOutcome::Failure(_) => 0,
        };
        let mut value = serde_json::to_value(&shard)?;
        for index in 0..count {
            let body = bodies.next().unwrap_or_default();
            let (key, text) = match String::from_utf8(body) {
                Ok(text) => ("data", text),
                Err(error) => ("data_base64", encoding::base64(error.as_bytes())),
            };
            value["page"]["entries"][index][key] = Value::String(text);
        }

        lines.extend(line(&value)?);
    }
    Ok(lines)
}

pub(crate) async fn tail(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Result<Json<Vec<ShardTail>>> {
    let ledger = ledger(&context, &name, Access::Read).await?.ledger;
    let request: TailRequest = json_body(body, MAX_SHARDS_BODY, "invalid tail of shards").await?;
    let request = Valid::create(request)?;
    Ok(Json(
        context
            .gateway
            .ledgers
            .tails(ledger, &request.shards)
            .await?,
    ))
}

// Appends to many shards: the entries of each in their order, up to the first that
// isn't taken, and those of different shards beside each other. Each entry gets a
// line of the answer once it is known what came of it.
pub(crate) async fn append(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Unwritten> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    let body = read_body(body, MAX_APPENDS_BODY, "a request that appends")
        .await
        .map_err(Error::from)?;
    let appends = if is_lines(headers.get(CONTENT_TYPE)) {
        appends_of_lines(&body)?
    } else {
        appends_of_message(&body)?
    };
    range::check("appends", appends.len(), 1..=MAX_PAGE_ENTRIES).map_err(Error::from)?;
    let bytes: u64 = appends.iter().map(|(_, data)| len_u64(data.len())).sum();
    if bytes > MAX_PAGE_BYTES {
        return Err(Error::invalid(format!(
            "one request appends at most {MAX_PAGE_BYTES} bytes of entries"
        ))
        .into());
    }

    let mut shards: BTreeMap<u32, ToShard> = BTreeMap::new();
    for (position, (to, data)) in appends.into_iter().enumerate() {
        shards
            .entry(to.shard)
            .or_default()
            .push(position, &to, data);
    }

    let lines = stream::iter(shards)
        .map(move |(number, shard)| {
            let ledger = ledger.clone();
            async move { shard.append(&ledger, number).await }
        })
        .buffer_unordered(SHARDS_AT_ONCE);
    Ok(respond(LINES, Body::from_stream(lines)))
}

type ToAppend = (AppendTo, Vec<u8>);

fn appends_of_message(body: &[u8]) -> Result<Vec<ToAppend>> {
    let (appends, bodies): (Vec<AppendTo>, _) = entries::decode_message(body)?;
    if appends.len() != bodies.len()
        || appends
            .iter()
            .any(|to| to.data.is_some() || to.data_base64.is_some())
    {
        return Err(Error::invalid(
            "the entries follow the list of appends, one frame each",
        ));
    }
    Ok(appends.into_iter().zip(bodies).collect())
}

fn appends_of_lines(body: &[u8]) -> Result<Vec<ToAppend>> {
    body.split(|byte| *byte == b'\n')
        .filter(|line| !line.trim_ascii().is_empty())
        .map(|line| {
            let mut to: AppendTo = serde_json::from_slice(line).map_err(|error| {
                Error::invalid("each line is one append as JSON").with_source(error)
            })?;
            let data = match (to.data.take(), to.data_base64.take()) {
                (Some(text), None) => text.into_bytes(),
                (None, Some(encoded)) => encoding::from_base64(&encoded).map_err(|error| {
                    Error::invalid("data_base64 is not base64").with_source(error)
                })?,
                _ => {
                    return Err(Error::invalid(
                        "each line has the entry as data or as data_base64",
                    ));
                }
            };
            Ok((to, data))
        })
        .collect()
}

// The entries of a request for one shard, with their positions in the request.
#[derive(Default)]
struct ToShard {
    positions: Vec<usize>,

    appends: Vec<Append>,

    bodies: Vec<Vec<u8>>,
}

impl ToShard {
    fn push(&mut self, position: usize, to: &AppendTo, data: Vec<u8>) {
        self.positions.push(position);
        self.appends.push(Append {
            request_id: to.request_id.unwrap_or_else(RequestId::new),
            epoch: to.epoch,
            expect_next: to.expect_next,
        });
        self.bodies.push(data);
    }

    // The lines of the answer. If the call failed as a whole, every entry has its
    // failure, since any of them may have been written.
    async fn append(self, ledger: &Ledger, shard: u32) -> Result<Bytes> {
        let Self {
            positions,
            appends,
            bodies,
        } = self;
        let call = Call::Append {
            writer: ledger.writer,
            appends,
        };
        let told = ledger
            .calls
            .call(ledger.ledger, shard, call, bodies)
            .await
            .and_then(|(answer, _)| match answer {
                Answer::Appended { outcomes } if outcomes.len() == positions.len() => Ok(outcomes),
                _ => Err(Error::unexpected_reply(SEQUENCER)),
            });
        let outcomes = told.unwrap_or_else(|error| {
            let failed = AppendOutcome::Failed(write_failure(&error));
            vec![failed; positions.len()]
        });
        let mut lines = Vec::new();
        for (append, outcome) in positions.iter().zip(outcomes) {
            let outcome = match outcome {
                AppendOutcome::Skipped { after } => AppendOutcome::Skipped {
                    after: positions.get(after).copied().unwrap_or(*append),
                },
                outcome => outcome,
            };
            lines.extend(line(&ShardAppend {
                append: *append,
                shard,
                outcome,
            })?);
        }
        Ok(Bytes::from(lines))
    }
}
