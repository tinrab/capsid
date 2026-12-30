use std::time::Duration;

use capsid_client::Attachment;
use capsid_core::Category;
use capsid_host::{net::body::full, with_deadline};
use capsid_model::egress::RefusalReason;
use hyper::{Method, Request, client::conn::http1::Builder, header, header::HeaderValue, upgrade};
use hyper_util::rt::TokioIo;

use crate::{
    access::{Destination, Via},
    error::{Error, Result},
    gateway::{Authority, Gateway, credential, http::MAX_HEADERS, tls::Protocol},
};

// The far end of a tunnel may be a phone.
const TUNNEL_TIMEOUT: Duration = Duration::from_secs(20);

impl<A: Authority> Gateway<A> {
    // Connects to a host, through the customer's proxy if the policy names one.
    pub(crate) async fn dial(&self, to: &Destination) -> Result<Attachment> {
        let terms = self.terms();
        let Some(via) = &terms.policy.via else {
            return self.reach(to).await;
        };
        let login = via
            .login
            .as_ref()
            .map(|login| {
                let password = credential::value(&terms, &login.secret)?;
                credential::basic(&login.username(self.instance), password)
            })
            .transpose()?;
        let proxy = self.reach_proxy(via).await?;
        with_deadline(TUNNEL_TIMEOUT, "proxy tunnel", tunnel(proxy, to, login)).await?
    }

    async fn reach(&self, to: &Destination) -> Result<Attachment> {
        let connecting = async { self.resolver.resolve(to).await?.connect().await };
        match connecting.await {
            Ok(stream) => Ok(Box::new(stream)),
            Err(error) => {
                if error.category() == Category::PermissionDenied {
                    self.record.refuse(
                        to.host.as_str(),
                        Some(to.port),
                        RefusalReason::ProtectedAddress,
                    );
                }
                Err(error)
            }
        }
    }

    async fn reach_proxy(&self, via: &Via) -> Result<Attachment> {
        let stream = self.reach(&via.proxy).await?;
        if !via.tls {
            return Ok(stream);
        }

        let (stream, _) = self
            .connector
            .connect(&via.proxy.host, &[Protocol::Http1], stream)
            .await?;
        Ok(Box::new(stream))
    }
}

async fn tunnel(
    proxy: Attachment,
    to: &Destination,
    login: Option<HeaderValue>,
) -> Result<Attachment> {
    let lost = |error| Error::internal("the proxy ended the connection").with_source(error);
    let (mut sender, connection) = Builder::new()
        .max_headers(MAX_HEADERS)
        .handshake(TokioIo::new(proxy))
        .await
        .map_err(lost)?;
    let authority = format!("{}:{}", to.host, to.port);
    let mut request = Request::builder()
        .method(Method::CONNECT)
        .uri(&authority)
        .header(header::HOST, &authority)
        .body(full(""))?;
    if let Some(login) = login {
        request
            .headers_mut()
            .insert(header::PROXY_AUTHORIZATION, login);
    }

    let opening = async {
        let reply = sender.send_request(request).await.map_err(lost)?;
        if !reply.status().is_success() {
            return Err(Error::internal(format!(
                "the proxy answered with status {}",
                reply.status().as_u16()
            )));
        }
        upgrade::on(reply).await.map_err(lost)
    };
    // The driver ends with the upgrade that it hands over.
    let (upgraded, ()) = tokio::try_join!(opening, async {
        connection.with_upgrades().await.map_err(lost)
    })?;
    Ok(Box::new(TokioIo::new(upgraded)))
}
