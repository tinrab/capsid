mod error;
mod task;
#[cfg(test)]
mod testing;

pub use crate::{
    error::{Error, Result},
    task::{Invocation, SUBCOMMAND, Task, executable},
};
