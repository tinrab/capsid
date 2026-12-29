mod error;
mod postgres;

pub use self::{
    error::{Error, Result},
    postgres::{Admin, Operation, execute},
};
