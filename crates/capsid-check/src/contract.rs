use std::time::Duration;

use capsid_core::{ErrorReport as _, named_enum, truncate};
use capsid_history::{Answer, Call, Item, Page, Stage};
use http::{
    Method, Request, StatusCode,
    header::{ETAG, HeaderName, IF_MATCH, IF_NONE_MATCH},
};
use http_body_util::Full;
use hyper::body::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    http::{Address, Answered, Unanswered, send},
};

// How long a client waits for an answer. After it nobody knows.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(2);

// A split can wait for shards that were just made.
const SPLIT_TIMEOUT: Duration = Duration::from_secs(5);

const MAX_REASON_BYTES: usize = 200;

named_enum! {
    // What a database may leave out; it always answers gets and puts.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Extra {
        Swap = "cas",
        Delete = "delete",
        // A delete of a key only while it has a version.
        DeleteIf = "delete_if",
        Add = "add",
        Range = "range",
        Split = "split",
        Retry = "retry",
    }
}

// Names a write, so that the database does it once however often it is sent.
const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");

// One operation as a client asks for it.
pub(crate) struct Asked {
    pub(crate) call: Call,

    // The version that a `cas` expects; without one, the key has to be
    // absent.
    pub(crate) version: Option<String>,

    // The key holds a list.
    pub(crate) list: bool,

    // What a write is recognized by if it is sent again.
    pub(crate) id: Option<String>,
}

pub(crate) struct Outcome {
    pub(crate) stage: Stage,

    pub(crate) answer: Option<Answer>,

    // The version that the answer names.
    pub(crate) version: Option<String>,

    pub(crate) status: Option<StatusCode>,

    pub(crate) error: Option<String>,

    // The answer isn't what the contract says.
    pub(crate) broken: bool,
}

// How the database answered when it was told to split a shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Split {
    Done,

    // It can't now, or this shard not at all.
    Refused(String),

    Unknown(String),

    // It doesn't know the request.
    Unsupported,
}

// no-slop-allow: require-deny-unknown-fields -- the database that is tested writes it
#[derive(Deserialize)]
struct Items {
    items: Vec<Entry>,

    next: Option<String>,
}

// no-slop-allow: require-deny-unknown-fields -- the database that is tested writes it
#[derive(Deserialize)]
struct Entry {
    key: String,

    value: String,
}

// Has the database split the shard that `key` is in, where it likes.
pub(crate) async fn split(address: &Address, key: &str) -> Result<Split> {
    let request = Request::builder()
        .method(Method::POST)
        .uri(format!("/kv-test/split?key={key}"))
        .body(Full::default())
        .map_err(|error| Error::internal("the request can't be made").with_source(error))?;
    Ok(match send(address, request, SPLIT_TIMEOUT).await {
        Ok(answered) => match answered.status {
            status if status.is_success() => Split::Done,
            StatusCode::NOT_FOUND
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::NOT_IMPLEMENTED => Split::Unsupported,
            status if refused(status) => Split::Refused(answered.reason()),
            _ => Split::Unknown(answered.reason()),
        },
        Err(Unanswered::Unsent(error)) => Split::Refused(error.report().to_string()),
        Err(Unanswered::Unknown(error)) => Split::Unknown(error.report().to_string()),
    })
}

// A refusal and a 503 say that nothing was done. After every other failure,
// nobody knows.
fn refused(status: StatusCode) -> bool {
    status.is_client_error() || status == StatusCode::SERVICE_UNAVAILABLE
}

impl Answered {
    fn reason(&self) -> String {
        let text = String::from_utf8_lossy(&self.body);
        format!(
            "HTTP {}: {}",
            self.status.as_u16(),
            truncate(text.trim(), MAX_REASON_BYTES)
        )
    }
}

impl From<Call> for Asked {
    fn from(call: Call) -> Self {
        Self {
            call,
            version: None,
            list: false,
            id: None,
        }
    }
}

impl Asked {
    pub(crate) fn read(key: String, list: bool) -> Self {
        Self {
            list,
            ..Self::from(Call::Read { key })
        }
    }

    // Keys and values are plain text of the check, so no path needs an
    // escape.
    fn request(&self) -> Result<Request<Full<Bytes>>> {
        let (method, path, body) = match &self.call {
            Call::Read { key } => (Method::GET, format!("/kv/{key}"), ""),
            Call::Write { key, value } => (Method::PUT, format!("/kv/{key}"), value.as_str()),
            Call::Swap {
                key, to: Some(to), ..
            } => (Method::PUT, format!("/kv/{key}"), to.as_str()),
            Call::Swap { key, to: None, .. } | Call::Delete { key } => {
                (Method::DELETE, format!("/kv/{key}"), "")
            }
            Call::Add { key, element } => (Method::POST, format!("/kv/{key}"), element.as_str()),
            Call::Range { from, to, limit } => (
                Method::GET,
                format!("/kv?from={from}&to={to}&limit={limit}"),
                "",
            ),
        };
        let builder = Request::builder().method(method).uri(path);
        let builder = match (&self.call, &self.version) {
            (Call::Swap { .. }, Some(version)) => builder.header(IF_MATCH, version),
            (Call::Swap { .. }, None) => builder.header(IF_NONE_MATCH, "*"),
            _ => builder,
        };
        let builder = match &self.id {
            Some(id) => builder.header(IDEMPOTENCY_KEY, id),
            None => builder,
        };
        builder
            .body(Full::from(Bytes::copy_from_slice(body.as_bytes())))
            .map_err(|error| Error::internal("the request can't be made").with_source(error))
    }

    pub(crate) async fn ask(&self, address: &Address) -> Outcome {
        let request = match self.request() {
            Ok(request) => request,
            Err(error) => return self.unanswered(true, error.report().to_string()),
        };
        match send(address, request, ANSWER_TIMEOUT).await {
            Ok(answered) => self.outcome(&answered),
            Err(Unanswered::Unsent(error)) => self.unanswered(true, error.report().to_string()),
            Err(Unanswered::Unknown(error)) => self.unanswered(false, error.report().to_string()),
        }
    }

    fn unanswered(&self, unsent: bool, error: String) -> Outcome {
        Outcome {
            stage: if unsent { Stage::Fail } else { self.unknown() },
            answer: None,
            version: None,
            status: None,
            error: Some(error),
            broken: false,
        }
    }

    // A read that got no answer did nothing.
    fn unknown(&self) -> Stage {
        match self.call {
            Call::Read { .. } | Call::Range { .. } => Stage::Fail,
            _ => Stage::Info,
        }
    }

    fn outcome(&self, answered: &Answered) -> Outcome {
        let version = answered
            .headers
            .get(ETAG)
            .and_then(|version| version.to_str().ok())
            .map(str::to_owned);
        let status = answered.status;
        let absent = status == StatusCode::NOT_FOUND && matches!(self.call, Call::Read { .. });
        let answer = if absent {
            Some(if self.list {
                Answer::Elements(Vec::new())
            } else {
                Answer::Value(None)
            })
        } else if status.is_success() {
            match self.parse(&answered.body) {
                Ok(answer) => answer,
                Err(error) => {
                    return Outcome {
                        stage: Stage::Fail,
                        answer: None,
                        version,
                        status: Some(status),
                        error: Some(error.report().to_string()),
                        broken: true,
                    };
                }
            }
        } else {
            return Outcome {
                stage: if refused(status) {
                    Stage::Fail
                } else {
                    self.unknown()
                },
                answer: None,
                version,
                status: Some(status),
                error: Some(answered.reason()),
                broken: false,
            };
        };
        Outcome {
            stage: Stage::Ok,
            answer,
            version,
            status: Some(status),
            error: None,
            broken: false,
        }
    }

    fn parse(&self, body: &Bytes) -> Result<Option<Answer>> {
        let text = || {
            str::from_utf8(body)
                .map_err(|error| Error::invalid("the value isn't text").with_source(error))
        };
        Ok(match self.call {
            Call::Read { .. } if self.list => Some(Answer::Elements(
                text()?.lines().map(str::to_owned).collect(),
            )),
            Call::Read { .. } => Some(Answer::Value(Some(text()?.to_owned()))),
            Call::Range { .. } => {
                let page: Items = serde_json::from_slice(body).map_err(|error| {
                    Error::invalid("it isn't a page of a range").with_source(error)
                })?;
                Some(Answer::Page(Page {
                    items: page
                        .items
                        .into_iter()
                        .map(|Entry { key, value }| Item { key, value })
                        .collect(),
                    next: page.next,
                }))
            }
            _ => None,
        })
    }
}
