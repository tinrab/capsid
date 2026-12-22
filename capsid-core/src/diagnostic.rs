use std::{collections::HashMap, fmt, hash::Hash};

use serde::{Deserialize, Serialize};

use crate::named_enum;

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Level {
        Info = "info",
        Warning = "warning",
        #[default]
        Error = "error",
    }
}

// Every background failure goes through here, in host and guest programs
// alike, so a switch to a structured logger changes one place.
pub fn emit(level: Level, message: fmt::Arguments<'_>) {
    // no-slop-allow: no-library-printing -- the one place library diagnostics reach stderr
    eprintln!("{level}: {message}");
}

#[macro_export]
macro_rules! diagnostic_info {
    ($($argument:tt)*) => {
        $crate::diagnostic::emit($crate::diagnostic::Level::Info, format_args!($($argument)*))
    };
}

#[macro_export]
macro_rules! diagnostic_warning {
    ($($argument:tt)*) => {
        $crate::diagnostic::emit($crate::diagnostic::Level::Warning, format_args!($($argument)*))
    };
}

#[macro_export]
macro_rules! diagnostic_error {
    ($($argument:tt)*) => {
        $crate::diagnostic::emit($crate::diagnostic::Level::Error, format_args!($($argument)*))
    };
}

// The last failure of repeated work, reported once each time it changes so
// that a loop which keeps failing the same way does not flood the log.
#[derive(Debug, Default)]
pub struct Repeated {
    level: Level,

    last: Option<String>,
}

impl Repeated {
    pub const fn at(level: Level) -> Self {
        Self { level, last: None }
    }

    pub fn update(&mut self, what: &str, failure: Option<String>) {
        if let Some(failure) = &failure
            && self.last.as_ref() != Some(failure)
        {
            emit(self.level, format_args!("{what}: {failure}"));
        }

        self.last = failure;
    }

    pub fn last(&self) -> Option<&str> {
        self.last.as_deref()
    }
}

// The same for work that repeats for each of several keys, such as instances
// or peers.
#[derive(Debug)]
pub struct RepeatedBy<K> {
    level: Level,

    last: HashMap<K, Repeated>,
}

impl<K> Default for RepeatedBy<K> {
    fn default() -> Self {
        Self::at(Level::default())
    }
}

impl<K> RepeatedBy<K> {
    pub fn at(level: Level) -> Self {
        Self {
            level,
            last: HashMap::new(),
        }
    }
}

impl<K: Eq + Hash> RepeatedBy<K> {
    pub fn update(&mut self, key: K, what: &str, failure: Option<String>) {
        if failure.is_none() {
            self.last.remove(&key);
            return;
        }

        let level = self.level;
        self.last
            .entry(key)
            .or_insert_with(|| Repeated::at(level))
            .update(what, failure);
    }

    // Forgets the keys that are gone.
    pub fn retain(&mut self, kept: impl Fn(&K) -> bool) {
        self.last.retain(|key, _| kept(key));
    }
}

pub use crate::{
    diagnostic_error as error, diagnostic_info as info, diagnostic_warning as warning,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_key_that_recovers_or_goes_away_is_forgotten() {
        let mut repeated = RepeatedBy::at(Level::Info);
        for key in [1, 2, 3] {
            repeated.update(key, "expected by this test", Some("failure".to_owned()));
        }

        repeated.update(1, "expected by this test", None);
        repeated.retain(|key| *key != 2);
        assert_eq!(repeated.last.keys().collect::<Vec<_>>(), [&3]);
    }
}
