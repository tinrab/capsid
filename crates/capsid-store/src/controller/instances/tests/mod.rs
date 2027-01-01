mod change;
mod copies;
mod creation;
mod lifecycle;

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DesiredState, ObservedState, OperationKind, OperationState, RequestId,
    logs::{LogStream, RetainedLog},
    time::UnixMillis,
};

use crate::{controller::*, testing::spec};
