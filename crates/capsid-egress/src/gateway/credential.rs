use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_model::{SecretName, api::valid_credential, egress::CredentialForm};
use hyper::header::{HeaderName, HeaderValue};
use zeroize::Zeroizing;

use crate::{
    error::{Error, Result},
    lease::Terms,
};

// The header that carries the secret.
pub(crate) fn header(
    terms: &Terms,
    secret: &SecretName,
    form: &CredentialForm,
) -> Result<(HeaderName, HeaderValue)> {
    let name = HeaderName::try_from(form.header())
        .map_err(|error| Error::internal("invalid header name").with_source(error))?;
    let value = value(terms, secret)?;
    let value = match form {
        CredentialForm::Bearer => sensitive(&Zeroizing::new(format!("Bearer {value}"))),
        CredentialForm::Basic { user } => basic(CredentialForm::basic_user(user.as_deref()), value),
        CredentialForm::Header(_) => sensitive(value),
    }?;
    Ok((name, value))
}

// A text file ends in a line break that isn't part of the key.
pub(crate) fn value<'a>(terms: &'a Terms, secret: &SecretName) -> Result<&'a str> {
    let value = terms
        .secrets
        .get(secret)
        .ok_or_else(|| Error::internal(format!("the secret {secret} is missing")))?
        .expose()
        .trim_end_matches(['\r', '\n']);
    if !valid_credential(value.as_bytes()) {
        return Err(Error::invalid(format!(
            "the secret {secret} can't go into a header, since it isn't one word of visible ASCII"
        )));
    }
    Ok(value)
}

pub(crate) fn basic(user: &str, password: &str) -> Result<HeaderValue> {
    let pair = Zeroizing::new(format!("{user}:{password}"));
    let encoded = Zeroizing::new(STANDARD.encode(pair.as_bytes()));
    sensitive(&Zeroizing::new(format!("Basic {}", encoded.as_str())))
}

fn sensitive(text: &str) -> Result<HeaderValue> {
    let mut value = HeaderValue::from_str(text)
        .map_err(|error| Error::internal("invalid credential header").with_source(error))?;
    value.set_sensitive(true);
    Ok(value)
}
