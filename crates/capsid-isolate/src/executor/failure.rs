use reqwest::StatusCode;

use crate::body::{BodyError, Left};

// Why a version did not load. A script's author reads these, in the failed
// version and in its records.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LoadError {
    // V8's own message for a module that does not compile or link, or for an
    // exception its evaluation threw.
    #[error("{module}: {message}")]
    Script { module: String, message: String },

    #[error("{0}: execution was terminated")]
    Terminated(String),

    #[error("{0}: V8 could not allocate the module")]
    Allocation(String),

    #[error("the main module {0} is not in the version")]
    MissingMain(String),

    #[error("{0}: top-level await waits for I/O, which a script cannot do while it loads")]
    PendingAwait(String),

    #[error("{0}: the main module exports no handlers and no classes")]
    NoHandler(String),

    #[error("the runtime failed to start: {0}")]
    Runtime(String),

    #[error("the script's env cannot be encoded")]
    Environment(#[from] serde_json::Error),

    #[error("the isolate cannot be shared between turns: {0}")]
    Shared(v8::IntoSharedErrorKind),

    #[error("evaluating the modules exceeded the startup CPU limit")]
    StartupCpu,

    #[error("the script exceeded its memory limit")]
    Memory,

    #[error(
        "the script's memory limit of {memory_mib} MiB is more than the {budget_mib} MiB of isolate heap its script host's memory allows"
    )]
    Heap { memory_mib: u32, budget_mib: u64 },

    #[error("the script host's isolate heap is held by running scripts")]
    Busy,
}

// Why a script's `fetch` failed; the script receives its report as a
// TypeError.
#[derive(Debug, thiserror::Error)]
pub(crate) enum FetchError {
    #[error("{0} is not a valid method")]
    Method(String),

    #[error("{url} is not a valid URL")]
    Url {
        url: String,

        source: url::ParseError,
    },

    #[error("fetch supports http and https, not {0}")]
    Scheme(String),

    #[error("fetch failed")]
    Send(#[source] reqwest::Error),

    #[error(
        "the server redirected with {0}, which repeats the request's body; a stream can be sent once"
    )]
    Redirect(StatusCode),

    #[error("reading the body failed")]
    Body(#[source] BodyError),

    #[error(transparent)]
    Left(#[from] Left),

    // The script or the end of its invocation cancelled it.
    #[error("the request was cancelled")]
    Cancelled,

    #[error("the response cannot be encoded")]
    Encode(#[from] serde_json::Error),

    // The calling object was reset before its output gate opened.
    #[error("the durable was reset: {0}")]
    Reset(String),

    // Why a call to another object got no response.
    #[error("{0}")]
    Durable(String),
}

impl FetchError {
    // A misused API is a TypeError, as in browsers; a failed call to an
    // object is a plain Error.
    pub(crate) fn is_type_error(&self) -> bool {
        !matches!(self, Self::Reset(_) | Self::Durable(_))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("expected bytes")]
pub(crate) struct NotBytes;

#[derive(Debug, thiserror::Error)]
#[error("the script made more subrequests than its limit")]
pub(crate) struct SubrequestLimit;

// Why `ctx.storage.sql` refused its parameters; the script receives it as a
// TypeError.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ParameterError {
    #[error("SQL parameters are an array")]
    NotArray,

    #[error("a SQL parameter could not be read")]
    Unreadable,

    #[error("a SQL parameter is a BigInt that fits in 64 bits")]
    BigInt,

    #[error("a SQL parameter is null, a boolean, a number, a BigInt, a string, or bytes")]
    Kind,
}
