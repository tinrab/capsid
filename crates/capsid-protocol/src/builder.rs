use capsid_core::units::KIB;
use serde::{Deserialize, Serialize};

use crate::{AttemptId, ContentDigest, image::ImageFailure};

pub const VERSION: u32 = 4;

pub const BUNDLE_SCHEMA_VERSION: u32 = 12;

pub const PREPARER: &str = "capsid-builder-0.1.0/umoci-0.6.0/ext4-10";

pub const BLOCK_SIZE: u64 = 4 * KIB;

// What the builder's input disk has: the request, and the image as an OCI
// layout in which it's named `LAYOUT_REFERENCE`.
pub const INPUT_REQUEST: &str = "request.json";

pub const INPUT_LAYOUT: &str = "layout";

pub const LAYOUT_REFERENCE: &str = "capsid";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub version: u32,

    pub attempt: AttemptId,

    pub image: ContentDigest,
}

// The builder prints it once the output disk is whole.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub request: Request,

    pub output_bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailureReport {
    pub attempt: AttemptId,

    pub failure: ImageFailure,
}
