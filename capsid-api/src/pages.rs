use axum::{
    Json,
    http::{HeaderName, HeaderValue},
    response::{IntoResponse, Response},
};
use capsid_database::records::Page;
use capsid_error::Error;
use capsid_model::api::NEXT_HEADER;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PageQuery {
    pub after: Option<String>,
}

// The body is a plain list, which the access filter can narrow. A narrowed page
// may be short or empty without being the last, so a header says where to go on.
pub(crate) struct Listed<T>(pub Page<T>);

impl<T: Serialize> IntoResponse for Listed<T> {
    fn into_response(self) -> Response {
        let Page { records, next } = self.0;
        let mut response = Json(records).into_response();
        if let Some(next) = next {
            let Ok(next) = HeaderValue::from_str(&next) else {
                return Error::internal("a record ID is not a header value").into_response();
            };
            response
                .headers_mut()
                .insert(HeaderName::from_static(NEXT_HEADER), next);
        }
        response
    }
}
