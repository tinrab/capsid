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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_query_encodes_its_values() {
        let path = Query::new("/v1/access")
            .with("subject", "person/okta/ana+test@example.com")
            .with_some("after", None::<u64>)
            .with("name", "two words&more")
            .into_path();
        assert_eq!(
            path,
            "/v1/access?subject=person%2Fokta%2Fana%2Btest%40example.com&name=two+words%26more"
        );
        assert_eq!(Query::new("/v1/access").into_path(), "/v1/access");
    }
}
