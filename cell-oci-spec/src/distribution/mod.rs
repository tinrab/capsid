mod models;
mod reference;

pub use models::{ErrorInfo, ErrorResponse, TagList};
pub use reference::{Reference, Registry, RepositoryName, Selector, Tag};

use crate::ValidationError;

pub const SPEC_VERSION: &str = "1.1.1";

crate::string_enum! {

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

pub mod legacy {
    pub use super::models::RepositoryList;
}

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
