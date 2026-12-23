use url::Url;

use crate::error::{Error, Result};

const MAX_URL_BYTES: usize = 2048;

pub(crate) const HTTPS: &[&str] = &["https"];

pub(crate) const HTTP_OR_HTTPS: &[&str] = &["http", "https"];

// The error leaves the URL out, since it may carry credentials.
pub(crate) fn web_url(what: &str, value: &str, schemes: &[&str]) -> Result<Url> {
    let invalid = || {
        Error::invalid(format!(
            "{what} must be an {} URL of at most {MAX_URL_BYTES} bytes, without credentials or a fragment",
            schemes.join(" or ")
        ))
    };
    if value.len() > MAX_URL_BYTES {
        return Err(invalid());
    }

    let url = Url::parse(value).map_err(|error| invalid().with_source(error))?;
    if !schemes.contains(&url.scheme())
        || url.host_str().is_none_or(str::is_empty)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(url)
}
