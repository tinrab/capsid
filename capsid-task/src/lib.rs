mod error;
mod task;

pub use crate::{
    error::{Error, Result},
    task::{Invocation, SUBCOMMAND, Task, TaskKind, executable},
};
