use std::result;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{path}: {message}")]
pub struct ValidationError {
    pub path: String,

    pub message: &'static str,
}

impl ValidationError {
    pub(crate) fn invalid(message: &'static str) -> Self {
        Self {
            path: String::new(),
            message,
        }
    }

    pub fn at(mut self, segment: impl AsRef<str>) -> Self {
        let escaped = segment.as_ref().replace('~', "~0").replace('/', "~1");
        self.path = format!("/{escaped}{}", self.path);
        self
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{path}: invalid OCI JSON")]
    Decode {
        path: String,

        #[source]
        source: serde_json::Error,
    },

    #[error(transparent)]
    Validation(#[from] ValidationError),

    #[error("OCI JSON encoding failed")]
    Encode(#[source] serde_json::Error),
}

pub type Result<T, E = Error> = result::Result<T, E>;
