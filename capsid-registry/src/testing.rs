use std::{error, result};

pub(crate) type Result<T = (), E = Box<dyn error::Error + Send + Sync>> = result::Result<T, E>;
