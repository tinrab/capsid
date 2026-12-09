mod error;
mod helper;
mod task;

pub use crate::{
    error::{Error, Result},
    helper::{Placement, spawn_helper},
    task::{Invocation, SUBCOMMAND, Task, TaskKind, executable},
};
