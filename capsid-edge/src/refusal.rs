use capsid_host::net::body;
use hyper::{
    Response, StatusCode,
    header::{self, HeaderValue},
};

use crate::body::ResponseBody;

// For a client that may try again.
const RETRY_AFTER_SECONDS: HeaderValue = HeaderValue::from_static("5");

// Why the edge answers a request itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    Invalid,
    Arguments,
    Key,
    NoRoute,
    Unauthorized,
    Origin,
    Link,
    Socket,
    Devtools,
    Rate,
    Spent,
    TooLarge,
    Busy,
    Unavailable,
    Moving,
    Failed,
    TimedOut,
    Raised,
    Cancelled,
}

impl Refusal {
    // For `map_err`. The cause ends here: the client's answer only says which
    // side is at fault, and a log would fill with what anyone can send.
    pub(crate) fn invalid<E>(_: E) -> Self {
        Self::Invalid
    }

    pub(crate) fn failed<E>(_: E) -> Self {
        Self::Failed
    }

    pub(crate) fn status(self) -> StatusCode {
        match self {
            Self::Invalid | Self::Arguments | Self::Key | Self::Socket => StatusCode::BAD_REQUEST,
            Self::NoRoute => StatusCode::NOT_FOUND,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Origin | Self::Link => StatusCode::FORBIDDEN,
            Self::Rate | Self::Spent => StatusCode::TOO_MANY_REQUESTS,
            Self::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Busy | Self::Unavailable | Self::Moving | Self::Devtools => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            Self::Failed => StatusCode::BAD_GATEWAY,
            Self::TimedOut => StatusCode::GATEWAY_TIMEOUT,
            Self::Raised => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Cancelled => StatusCode::GONE,
        }
    }

    // As OpenAI's clients read an error.
    pub(crate) fn body(self) -> &'static str {
        match self {
            Self::Invalid => r#"{"error":{"message":"the request is invalid"}}"#,
            Self::Arguments => {
                r#"{"error":{"message":"the request body has to be a JSON object with the arguments"}}"#
            }
            Self::Key => r#"{"error":{"message":"the request names no valid durable key"}}"#,
            Self::NoRoute => r#"{"error":{"message":"there is nothing at this address"}}"#,
            Self::Unauthorized => r#"{"error":{"message":"the route needs a valid API key"}}"#,
            Self::Origin => {
                r#"{"error":{"message":"the request comes from a page of another host"}}"#
            }
            Self::Link => {
                r#"{"error":{"message":"the link has ended, or doesn't open this address"}}"#
            }
            Self::Socket => r#"{"error":{"message":"this address takes only a WebSocket"}}"#,
            Self::Devtools => {
                r#"{"error":{"message":"nothing answers for DevTools in the sandbox: it runs no browser of capsid browser start, or still starts"}}"#
            }
            Self::Rate => r#"{"error":{"message":"the API key has made too many requests"}}"#,
            Self::Spent => r#"{"error":{"message":"the budget for requests is used up"}}"#,
            Self::TooLarge => r#"{"error":{"message":"the request body is too large"}}"#,
            Self::Busy => r#"{"error":{"message":"too many requests are waiting"}}"#,
            Self::Unavailable => r#"{"error":{"message":"the service is not running"}}"#,
            Self::Moving => {
                r#"{"error":{"message":"the durable is moving to another host; try again"}}"#
            }
            Self::Failed => r#"{"error":{"message":"the service closed the connection"}}"#,
            Self::TimedOut => r#"{"error":{"message":"the service took too long"}}"#,
            Self::Raised => r#"{"error":{"message":"the function failed"}}"#,
            Self::Cancelled => r#"{"error":{"message":"the call was cancelled"}}"#,
        }
    }

    pub(crate) fn response(self) -> Response<ResponseBody> {
        let mut response = Response::new(body::full(self.body()));
        *response.status_mut() = self.status();
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        match self {
            Self::Unauthorized => {
                headers.insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            }
            Self::Rate | Self::Busy | Self::Unavailable | Self::Moving | Self::Devtools => {
                headers.insert(header::RETRY_AFTER, RETRY_AFTER_SECONDS);
            }
            _ => {}
        }
        response
    }
}
