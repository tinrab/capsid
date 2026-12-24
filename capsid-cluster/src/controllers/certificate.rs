use std::{sync::Arc, time::Duration};

use capsid_core::{
    ErrorReport as _,
    diagnostic::{Level, Repeated},
};
use capsid_error::Result;
use capsid_identity::{CERT_TTL, Identity, Signatory, SigningRequest};
use capsid_model::{cluster::Role, time::UnixMillis};
use tokio::time;

// How long before its end a controller replaces its own certificate.
const RENEWAL_MARGIN: Duration = Duration::from_hours(1);

const RENEWAL_INTERVAL: Duration = Duration::from_mins(1);

// Gives this controller a certificate, unless it has one that still lasts.
pub(crate) fn certify(identity: &Identity, signatory: &Signatory, now: UnixMillis) -> Result<()> {
    if signatory
        .expires_at()
        .is_some_and(|expires_at| expires_at > now + RENEWAL_MARGIN)
    {
        return Ok(());
    }

    let request = SigningRequest::generate()?;
    let certificate = capsid_identity::sign(
        identity,
        identity.node,
        Role::Controller,
        &request.csr,
        now,
        CERT_TTL,
    )?;
    Ok(signatory.install(certificate, request)?)
}

pub(crate) async fn renew(identity: Arc<Identity>, signatory: Arc<Signatory>) {
    let mut failure = Repeated::at(Level::Error);
    loop {
        time::sleep(RENEWAL_INTERVAL).await;
        let renewed = certify(&identity, &signatory, UnixMillis::now());
        failure.update(
            "controller certificate",
            renewed.err().map(|error| error.report().to_string()),
        );
    }
}
