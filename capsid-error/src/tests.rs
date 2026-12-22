use std::io;

use axum::http::StatusCode;
use capsid_core::{Category, ErrorReport as _, Failure, io_category, testing::Result};
use capsid_database::StoreError;
use capsid_model::PendingReason;
use capsid_protocol::image::FailureCategory;

use crate::Error;

#[test]
fn test_a_wrapped_store_failure_keeps_its_category() {
    let wrapped = StoreError::conflict("taken").into_io();
    assert_eq!(io_category(&wrapped), Category::Conflict);
    let twice = io::Error::other(io::Error::other(StoreError::busy("full").into_io()));
    assert_eq!(io_category(&twice), Category::Busy);
    let converted = StoreError::quota_exceeded("spent").into_io();
    assert_eq!(io_category(&converted), Category::QuotaExceeded);
    let typed = StoreError::NotLeader.into_io();
    assert_eq!(io_category(&typed), Category::Busy);
    assert_eq!(
        io_category(&io::Error::other("unclassified")),
        Category::Internal
    );
}

#[test]
fn test_a_wrapped_client_error_keeps_its_category() {
    let wrapped = capsid_client::Error::conflict("taken").into_io();
    assert_eq!(io_category(&wrapped), Category::Conflict);
    let moved = Error::from(capsid_client::Error::NotLeader);
    assert_eq!(moved.category(), Category::Busy);
    assert_eq!(moved.leader(), Some(None));
}

#[test]
fn test_a_wrapped_host_error_keeps_its_category() {
    let wrapped = capsid_host::Error::denied("not owned").into_io();
    assert_eq!(io_category(&wrapped), Category::PermissionDenied);
    let moved = Error::from(capsid_host::Error::timed_out("drain timed out"));
    assert_eq!(moved.category(), Category::TimedOut);
    let io = Error::from(capsid_host::Error::from(io::Error::from(
        io::ErrorKind::NotFound,
    )));
    assert!(matches!(io, Error::Io(_)));
}

#[test]
fn test_a_wrapped_identity_error_keeps_its_category() {
    let wrapped = Failure::wrap(capsid_identity::Error::invalid("not a request")).into_io();
    assert_eq!(io_category(&wrapped), Category::InvalidInput);
    let moved = Error::from(capsid_identity::Error::invalid("not a request"));
    assert_eq!(moved.category(), Category::InvalidInput);
    let io = Error::from(capsid_identity::Error::from(io::Error::from(
        io::ErrorKind::NotFound,
    )));
    assert!(matches!(io, Error::Io(_)));
}

#[test]
fn test_a_wrapped_runtime_error_keeps_its_category() {
    let wrapped = capsid_runtime::Error::conflict("command already attached").into_io();
    assert_eq!(io_category(&wrapped), Category::Conflict);
    let moved = Error::from(capsid_runtime::Error::unsupported("no docker runtime"));
    assert_eq!(moved.category(), Category::Unsupported);
    let pending = Error::from(capsid_runtime::Error::from(PendingReason::GpuCapacity));
    assert_eq!(pending.pending(), Some(PendingReason::GpuCapacity));
    assert_eq!(pending.category(), Category::Busy);
}

#[test]
fn test_an_error_survives_an_io_round_trip() {
    let quota = Error::quota_exceeded("spent").into_io();
    assert_eq!(io_category(&quota), Category::QuotaExceeded);
    let back = Error::from(quota);
    assert_eq!(back.category(), Category::QuotaExceeded);
    assert_eq!(back.to_string(), "spent");
    let invalid = Error::invalid("bad name").into_io();
    assert_eq!(invalid.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(io_category(&invalid).status(), 400);
}

#[test]
fn test_a_typed_error_keeps_its_leader_inside_a_failure() {
    let wrapped = Error::internal("leadership").with_source(StoreError::NotLeader);
    assert_eq!(wrapped.leader(), Some(None));
    let moved = Error::not_leader(Some("controller.example:7000".to_owned()));
    let wrapped = Error::internal("forwarded").with_source(moved);
    assert_eq!(wrapped.leader(), Some(Some("controller.example:7000")));
    let crossed = Error::from(StoreError::NotLeader.into_io());
    assert_eq!(crossed.leader(), Some(None));
}

#[test]
fn test_unparsable_json_is_invalid_input() -> Result {
    let error = Error::from(serde_json::from_slice::<u32>(b"[").err().ok_or("parsed")?);
    assert!(matches!(error, Error::Json(_)));
    assert_eq!(error.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

#[test]
fn test_image_failure_keeps_the_category_of_an_image_or_registry_error() {
    let registry = Error::from(capsid_registry::Error::Limit(
        capsid_image::Limit::DescriptorBytes,
    ));
    assert_eq!(
        registry
            .image_failure(FailureCategory::Unclassified)
            .category,
        FailureCategory::ResourceLimit
    );
    let image = Error::internal("image import failed").with_source(
        capsid_image::Error::unsupported("image has no Linux amd64 variant"),
    );
    assert_eq!(
        image.image_failure(FailureCategory::Unclassified).category,
        FailureCategory::GuestIncompatible
    );
}

#[test]
fn test_a_response_body_round_trips() -> Result {
    let bytes = serde_json::to_vec(&Error::conflict("taken"))?;
    let error = Error::response(StatusCode::SERVICE_UNAVAILABLE, &bytes);
    assert_eq!(error.category(), Category::Conflict);
    assert_eq!(error.report().to_string(), "taken");
    let text = Error::response(StatusCode::NOT_FOUND, b"plain text");
    assert_eq!(text.category(), Category::NotFound);
    let moved = Error::response(StatusCode::MISDIRECTED_REQUEST, b"");
    assert_eq!(moved.leader(), Some(None));
    Ok(())
}

#[test]
fn test_a_response_body_reports_the_whole_chain() -> Result {
    let error = Error::internal("outer").with_source(StoreError::conflict("taken").into_io());
    assert_eq!(error.to_string(), "outer");
    let body = Error::response(
        StatusCode::INTERNAL_SERVER_ERROR,
        &serde_json::to_vec(&error)?,
    );
    assert_eq!(body.to_string(), "outer: taken");
    Ok(())
}
