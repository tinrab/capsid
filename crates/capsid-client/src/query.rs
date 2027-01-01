use std::fmt::Display;

use url::form_urlencoded::byte_serialize;

// A route with a query, whose values are encoded as the daemon decodes them.
#[derive(Debug, Clone)]
pub struct Query(String);

impl Query {
    pub fn new(path: impl Into<String>) -> Self {
        Self(path.into())
    }

    // `name` is one of the route's own parameters and is not encoded.
    pub fn with(mut self, name: &str, value: impl Display) -> Self {
        self.0.push(if self.0.contains('?') { '&' } else { '?' });
        self.0.push_str(name);
        self.0.push('=');
        self.0.extend(byte_serialize(value.to_string().as_bytes()));
        self
    }

    pub fn with_some(self, name: &str, value: Option<impl Display>) -> Self {
        match value {
            Some(value) => self.with(name, value),
            None => self,
        }
    }

    pub fn into_path(self) -> String {
        self.0
    }
}
