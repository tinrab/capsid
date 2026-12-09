use std::{collections::BTreeMap, fmt::Display};

use capsid_core::{ErrorReport, diagnostic};
use capsid_error::Result;

// The last failure of each record that a pass of the control loop could not
// advance. A record that keeps failing the same way is logged once.
#[derive(Default)]
pub struct Failures {
    last: BTreeMap<(&'static str, String), String>,
}

impl Failures {
    // Keeps one record's failure from ending the pass for the ones after it.
    // A failure of the store itself concerns all of them and ends it.
    pub fn isolate(
        &mut self,
        kind: &'static str,
        record: impl Display,
        result: Result<()>,
    ) -> Result<()> {
        let error = match result {
            Ok(()) => {
                if !self.last.is_empty() {
                    self.last.remove(&(kind, record.to_string()));
                }
                return Ok(());
            }
            Err(error) if error.is_infrastructure() => return Err(error),
            // Waiting for room or for a cleanup is not a failure.
            Err(error) if error.is_busy() => return Ok(()),
            Err(error) => error.report().to_string(),
        };
        let key = (kind, record.to_string());
        if self.last.get(&key) != Some(&error) {
            diagnostic::error!("{kind} {record}: {error}");
            self.last.insert(key, error);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_error::Error;

    use super::*;

    #[test]
    fn test_one_records_failure_is_kept_until_it_advances_again() {
        let mut failures = Failures::default();
        let refused = || Err(Error::conflict("no replica"));
        assert!(failures.isolate("workload", "web", refused()).is_ok());
        assert!(failures.isolate("workload", "web", refused()).is_ok());
        assert_eq!(failures.last.len(), 1);
        assert!(failures.isolate("workload", "api", Ok(())).is_ok());
        assert_eq!(failures.last.len(), 1);
        assert!(failures.isolate("workload", "web", Ok(())).is_ok());
        assert!(failures.last.is_empty());
        assert!(
            failures
                .isolate("workload", "web", Err(Error::busy("cleanup")))
                .is_ok()
        );
        assert!(failures.last.is_empty());
    }
}
