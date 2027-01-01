use axum::{
    Json,
    http::{HeaderName, HeaderValue},
    response::{IntoResponse, Response},
};
use capsid_database::records::Page;
use capsid_error::{Error, Result};
use capsid_model::{api::NEXT_HEADER, cluster::Labels};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PageQuery {
    pub after: Option<String>,
}

// Of the instances, with every `tag=KEY=VALUE` that they must have.
#[derive(Default, Deserialize)]
#[serde(try_from = "Vec<(String, String)>")]
pub(crate) struct InstanceQuery {
    pub after: Option<String>,

    pub tags: Labels,
}

impl TryFrom<Vec<(String, String)>> for InstanceQuery {
    type Error = Error;

    fn try_from(pairs: Vec<(String, String)>) -> Result<Self> {
        let mut after = None;
        let mut tags = Vec::new();
        for (name, value) in pairs {
            match name.as_str() {
                "after" => after = Some(value),
                "tag" => {
                    let (key, value) = value
                        .split_once('=')
                        .ok_or_else(|| Error::invalid("a tag is written KEY=VALUE"))?;
                    tags.push((key.to_owned(), value.to_owned()));
                }
                _ => return Err(Error::invalid(format!("unknown parameter {name:?}"))),
            }
        }
        Ok(Self {
            after,
            tags: Labels::from_pairs(tags)?,
        })
    }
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
