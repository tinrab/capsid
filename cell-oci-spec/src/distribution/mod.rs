//! Distribution 1.1.1 response models and checked lexical references.
mod models;
mod reference;
use crate::ValidationError;
pub use models::{ErrorInfo, ErrorResponse, TagList};
pub use reference::{Reference, Registry, RepositoryName, Selector, Tag};

/// Version of the maintained distribution standard.
pub const SPEC_VERSION: &str = "1.1.1";
crate::string_enum! {
    /// Registry error code, retaining extension codes.
    ErrorCode {
        BlobUnknown => "BLOB_UNKNOWN", BlobUploadInvalid => "BLOB_UPLOAD_INVALID",
        BlobUploadUnknown => "BLOB_UPLOAD_UNKNOWN", DigestInvalid => "DIGEST_INVALID",
        ManifestBlobUnknown => "MANIFEST_BLOB_UNKNOWN", ManifestInvalid => "MANIFEST_INVALID",
        ManifestUnknown => "MANIFEST_UNKNOWN", NameInvalid => "NAME_INVALID", NameUnknown => "NAME_UNKNOWN",
        SizeInvalid => "SIZE_INVALID", Unauthorized => "UNAUTHORIZED", Denied => "DENIED",
        Unsupported => "UNSUPPORTED", TooManyRequests => "TOOMANYREQUESTS",
    }
    check = code_valid;
}
fn code_valid(value: &str) -> Result<(), ValidationError> {
    crate::validation::identifier(value)?;
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_uppercase() || byte == b'_')
    {
        return Err(crate::validation::invalid(
            "registry error codes require uppercase letters or underscores",
        ));
    }
    Ok(())
}
/// Compatibility responses inherited from Docker's registry API.
pub mod legacy {
    pub use super::models::RepositoryList;
}
/// Referrers responses use the image index representation.
#[cfg(feature = "image")]
pub type ReferrersResponse = crate::image::ImageIndex;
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
fn validate_repository_list(value: &models::RepositoryList) -> Result<(), ValidationError> {
    for (index, name) in value.repositories.iter().enumerate() {
        name.parse::<RepositoryName>()
            .map_err(|e| e.at(index.to_string()).at("repositories"))?;
    }
    Ok(())
}
fn validate_error_response(value: &ErrorResponse) -> Result<(), ValidationError> {
    if value.errors.is_empty() {
        return Err(
            crate::validation::missing("registry error response must contain an error")
                .at("errors"),
        );
    }
    Ok(())
}
