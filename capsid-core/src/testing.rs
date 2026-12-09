use std::{error, result};

pub type Result<T = (), E = Box<dyn error::Error>> = result::Result<T, E>;
