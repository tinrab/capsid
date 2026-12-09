mod error;
mod spawn;
mod task;

pub use crate::{
    error::{Error, Result},
    spawn::{Placement, spawn_helper},
    task::{Invocation, SUBCOMMAND, Task, TaskKind, executable},
};
