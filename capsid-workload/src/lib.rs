pub mod pool;

pub mod autoscale;
pub mod controller;
mod definition;
pub mod publishers;
pub mod sources;
pub mod updates;

pub use definition::read_definition;
pub use publishers::Publishers;

use capsid_error::Error;

// Store infrastructure failures are retried by the next poll instead of failing a replica.
fn infrastructure(error: &Error) -> bool {
    matches!(error, Error::Store(error) if error.is_infrastructure())
}
