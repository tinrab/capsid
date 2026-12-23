mod error;
mod spawn;
mod task;

pub use crate::{
    error::{Error, Result},
    spawn::{Placement, spawn_helper},
    task::{AttemptTask, Invocation, SUBCOMMAND, Task, executable},
};
