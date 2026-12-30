use std::{collections::HashMap, sync::Arc, time::Duration};

use capsid_identity::gateway_ca;
use capsid_model::egress::host::Hostname;
use rustls::ServerConfig;
use tokio::{sync::Mutex, time::Instant};

use crate::{
    error::{Error, Result},
    gateway::{Authority, tls::Protocol},
    lease::{Answer, Ask},
};

// A leaf holds for a day.
const RENEWAL_INTERVAL: Duration = Duration::from_hours(12);

// The certificates with which the gateway stands for the hosts that have a
// secret. They share a key that never leaves this process.
#[derive(Default)]
pub(crate) struct Certificates(Mutex<Issued>);

#[derive(Default)]
struct Issued {
    request: Option<gateway_ca::LeafRequest>,

    configs: HashMap<Hostname, (Arc<ServerConfig>, Instant)>,
}

impl Certificates {
    pub(crate) async fn config<A: Authority>(
        &self,
        host: &Hostname,
        protocol: Protocol,
        authority: &A,
    ) -> Result<Arc<ServerConfig>> {
        let mut issued = self.0.lock().await;
        let known = issued
            .configs
            .get(host)
            .filter(|(_, at)| at.elapsed() < RENEWAL_INTERVAL)
            .map(|(config, _)| Arc::clone(config));
        let config = match known {
            Some(config) => config,
            None => issued.renew(host, authority).await?,
        };
        let mut config = ServerConfig::clone(&config);
        config.alpn_protocols = vec![protocol.name()];
        Ok(Arc::new(config))
    }
}

impl Issued {
    async fn renew<A: Authority>(
        &mut self,
        host: &Hostname,
        authority: &A,
    ) -> Result<Arc<ServerConfig>> {
        let request = match &mut self.request {
            Some(request) => request,
            none => none.insert(gateway_ca::LeafRequest::generate()?),
        };
        let ask = Ask::Certify {
            host: host.clone(),
            request: request.pem().to_owned(),
        };
        let Answer::Certificate(chain) = authority.ask(ask).await? else {
            return Err(Error::unexpected_reply("the egress authority"));
        };
        let config = Arc::new(request.server_config(&chain)?);
        self.configs
            .insert(host.clone(), (Arc::clone(&config), Instant::now()));
        Ok(config)
    }
}
