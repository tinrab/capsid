use std::{io, thread, time::Duration};

use capsid_core::{ErrorReport, diagnostic::Repeated};

pub const ACCEPT_INTERVAL: Duration = Duration::from_millis(10);

const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

// Keeps a service accepting after a failed accept, such as one that ran out
// of file descriptors: the failure is reported when it changes, and a short
// wait keeps the loop from spinning until the cause has passed.
pub struct Acceptor {
    what: String,

    failure: Repeated,
}

impl Acceptor {
    pub fn new(service: &str) -> Self {
        Self {
            what: format!("{service} could not accept a connection"),
            failure: Repeated::default(),
        }
    }

    // The connection, or none after a failure that the next attempt may not
    // meet again.
    pub fn admit<T>(&mut self, accepted: io::Result<Option<T>>) -> Option<T> {
        match accepted {
            Ok(connection) => {
                self.failure.update(&self.what, None);
                connection
            }
            Err(error) => {
                self.failure
                    .update(&self.what, Some(error.report().to_string()));
                thread::sleep(ACCEPT_RETRY_DELAY);
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_failed_accept_does_not_end_the_service() {
        let mut acceptor = Acceptor::new("test service");
        let failed = acceptor.admit::<()>(Err(io::ErrorKind::ConnectionAborted.into()));
        assert!(failed.is_none());
        assert!(acceptor.failure.last().is_some());
        assert_eq!(acceptor.admit(Ok(Some(7))), Some(7));
        assert!(acceptor.failure.last().is_none());
    }
}
