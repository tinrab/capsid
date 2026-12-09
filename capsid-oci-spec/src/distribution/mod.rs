mod models;
mod reference;

pub use models::{ErrorInfo, ErrorResponse, TagList};
pub use reference::{Reference, Registry, RepositoryName, Selector, Tag};

#[cfg(feature = "image")]
use crate::image::ImageIndex;
use crate::{Validate, ValidationError, validation::identifier};

pub const SPEC_VERSION: &str = "1.1.1";

capsid_core::named_enum! {
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub enum ErrorCode {
        BlobUnknown = "BLOB_UNKNOWN",
        BlobUploadInvalid = "BLOB_UPLOAD_INVALID",
        BlobUploadUnknown = "BLOB_UPLOAD_UNKNOWN",
        DigestInvalid = "DIGEST_INVALID",
        ManifestBlobUnknown = "MANIFEST_BLOB_UNKNOWN",
        ManifestInvalid = "MANIFEST_INVALID",
        ManifestUnknown = "MANIFEST_UNKNOWN",
        NameInvalid = "NAME_INVALID",
        NameUnknown = "NAME_UNKNOWN",
        SizeInvalid = "SIZE_INVALID",
        Unauthorized = "UNAUTHORIZED",
        Denied = "DENIED",
        Unsupported = "UNSUPPORTED",
        TooManyRequests = "TOOMANYREQUESTS",
        _ => Other(String),
    }
    check = code_valid;
    error = ValidationError;
}

impl Validate for ErrorCode {
    fn validate(&self) -> Result<(), ValidationError> {
        code_valid(self.as_str())
    }
}

fn code_valid(value: &str) -> Result<(), ValidationError> {
    identifier(value)?;
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_uppercase() || byte == b'_')
    {
        return Err(ValidationError::invalid(
            "registry error codes require uppercase letters or underscores",
        ));
    }
    Ok(())
}

#[cfg(feature = "image")]
pub type ReferrersResponse = ImageIndex;

fn validate_tag_list(value: &TagList) -> Result<(), ValidationError> {
    value
        .name
        .parse::<RepositoryName>()
        .map_err(|e| e.at("name"))?;
    for (index, tag) in value.tags.iter().enumerate() {
        tag.parse::<Tag>()
            .map_err(|e| e.at(index.to_string()).at("tags"))?;
    }
    Ok(())
}

fn validate_error_response(value: &ErrorResponse) -> Result<(), ValidationError> {
    if value.errors.is_empty() {
        return Err(
            ValidationError::missing("registry error response must contain an error").at("errors"),
        );
    }
    Ok(())
}
