pub(crate) mod autoscale;
pub(crate) mod controller;
mod definition;
pub(crate) mod publishers;
pub(crate) mod sources;
pub(crate) mod updates;

pub use definition::read_definition;
pub(crate) use publishers::Publishers;

use capsid_error::Error;

// Store infrastructure failures are retried by the next poll instead of failing a replica.
fn infrastructure(error: &Error) -> bool {
    matches!(error, Error::Store(error) if error.is_infrastructure())
}
