use serde::{Deserialize, Serialize};

use crate::{
    CallId, FunctionId, RouteId,
    access::Principal,
    function::{Answer, KeptPart, NewCall, Part, PartRequest, StreamPage, StreamRequest},
};

// What an edge asks of the leader for a request to a function. The leader
// checks that the route leads to the function, and shows a caller only the
// calls that it made.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RouteCall {
    pub route: RouteId,

    pub function: FunctionId,

    pub caller: Principal,

    pub step: Step,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Step {
    KeepPart(Part),

    Submit(Box<NewCall>),

    Answer { call: CallId, wait_ms: u64 },

    Stream(StreamRequest),

    ResultPart(PartRequest),

    // The client has the result, so nobody needs it any more.
    Received { call: CallId },

    Cancel { call: CallId },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Reply {
    Done,

    Kept(KeptPart),

    // `None` while the call runs.
    Answer(Option<Box<Answer>>),

    Stream(StreamPage),

    Part(Part),
}
