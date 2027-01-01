use std::result;

use capsid_core::{Categorized, Category, Failure};

pub type Result<T, E = Error> = result::Result<T, E>;

const MISSING_ACCOUNT: &str = "urn:ietf:params:acme:error:accountDoesNotExist";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Failure(Failure),

    #[error("the ACME CA refused the request")]
    Acme(#[from] instant_acme::Error),

    #[error("the stored ACME account does not parse")]
    Credentials(#[source] serde_json::Error),

    #[error("the ACME CA's roots do not parse")]
    Roots(#[source] reqwest::Error),

    #[error("the HTTP client for the ACME CA could not be built")]
    Client(#[source] reqwest::Error),

    #[error("the ACME CA could not be reached")]
    Request(#[source] reqwest::Error),

    #[error(transparent)]
    Identity(#[from] capsid_identity::Error),
}

impl Error {
    capsid_core::failure_constructors!(no Io);

    pub fn category(&self) -> Category {
        match self {
            Self::Failure(failure) => failure.category(),
            Self::Acme(_) | Self::Request(_) => Category::Busy,
            Self::Credentials(_) | Self::Client(_) => Category::Internal,
            Self::Roots(_) => Category::InvalidInput,
            Self::Identity(error) => error.category(),
        }
    }

    // The CA no longer knows the account, so it has to be registered again.
    pub fn is_missing_account(&self) -> bool {
        matches!(
            self,
            Self::Acme(instant_acme::Error::Api(problem))
                if problem.r#type.as_deref() == Some(MISSING_ACCOUNT)
        )
    }
}

impl Categorized for Error {
    fn category(&self) -> Category {
        Self::category(self)
    }
}
