use crate::executor::ops::MAX_FETCH_BYTES;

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

    #[error("{0}: the default export is not an object with fetch or scheduled handlers")]
    NoHandler(String),

    #[error("the runtime failed to start: {0}")]
    Runtime(String),

    #[error("the script's env cannot be encoded")]
    Environment(#[from] serde_json::Error),

    #[error("the isolate cannot be shared between turns")]
    Shared,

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

    #[error("the response body is larger than {MAX_FETCH_BYTES} bytes")]
    TooLarge,

    #[error("the response cannot be encoded")]
    Encode(#[from] serde_json::Error),
}

#[derive(Debug, thiserror::Error)]
#[error("expected bytes")]
pub(crate) struct NotBytes;
