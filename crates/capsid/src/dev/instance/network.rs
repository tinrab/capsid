use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, Selector,
    api::route,
    private_network::{
        Attachment, CreateRequest, DnsLabel, Import, Inspection, Network, NetworkSpec,
        NetworkTarget, ServicePort,
    },
};

use crate::dev::Found;

// The private network of an instance, which its services and box share.
const NETWORK: &str = "dev";

// The ports the file's services provide on the instance's network.
fn provided(found: &Found) -> Result<Vec<ServicePort>> {
    let mut ports = Vec::new();
    for name in found.file.services.keys() {
        let (spec, _) = found.file.service(name)?;
        let service: DnsLabel = name.as_str().parse()?;
        for port in &spec.template.launch.exposed_ports {
            ports.push(ServicePort {
                service: service.clone(),
                port: *port,
            });
        }
    }
    Ok(ports)
}

// The ports of the services that `network` imports.
fn imported(network: &Network) -> Vec<ServicePort> {
    network
        .services
        .iter()
        .filter(|service| service.source.is_some())
        .flat_map(|service| {
            service.ports.iter().map(|port| ServicePort {
                service: service.name.clone(),
                port: *port,
            })
        })
        .collect()
}

// The instance's network and what its members reach on it.
pub(crate) struct Wiring {
    network: Network,

    provided: Vec<ServicePort>,

    imported: Vec<ServicePort>,
}

impl Wiring {
    // The network with the services that the file provides and imports, which
    // is created on first use; none for a file without either.
    pub(crate) async fn ensure(client: &Client, found: &Found) -> Result<Option<Self>> {
        let provided = provided(found)?;
        let imports = &found.file.dev.import;
        if provided.is_empty() && imports.is_empty() {
            return Ok(None);
        }

        let network = match find_network(client).await? {
            Some(network) if same_services(&network, &provided, imports) => network,
            Some(_) => {
                return Err(Error::conflict(
                    "the instance's network has other services than the file; run `capsid dev down --purge --yes` and `capsid dev up` again",
                ));
            }
            None => {
                let request = CreateRequest {
                    request_id: RequestId::new(),
                    spec: NetworkSpec {
                        name: NETWORK.parse()?,
                        services: provided.clone(),
                        ordinals: BTreeMap::new(),
                        holders: Default::default(),
                        addresses: BTreeMap::new(),
                        imports: imports.clone(),
                    },
                };
                client.post(route::NETWORKS, &request).await?
            }
        };
        Ok(Some(Self {
            imported: imported(&network),
            network,
            provided,
        }))
    }

    // A service provides its own ports and reaches the imported ones.
    pub(crate) fn of_service(&self, name: &str) -> Result<Attachment<NetworkTarget>> {
        let own = self
            .provided
            .iter()
            .filter(|port| port.service.as_str() == name)
            .cloned()
            .collect();
        self.attachment(own, self.imported.clone())
    }

    // The box reaches everything and provides nothing.
    pub(crate) fn of_box(&self) -> Result<Attachment<NetworkTarget>> {
        let allow = self
            .provided
            .iter()
            .chain(&self.imported)
            .cloned()
            .collect();
        self.attachment(Vec::new(), allow)
    }

    fn attachment(
        &self,
        provide: Vec<ServicePort>,
        allow: Vec<ServicePort>,
    ) -> Result<Attachment<NetworkTarget>> {
        let attachment = Attachment {
            network: self.network.id,
            provide,
            allow,
            callers: Vec::new(),
            http: Vec::new(),
        };
        self.network.validate_attachment(&attachment)?;
        Ok(attachment.into())
    }
}

fn same_services(network: &Network, provided: &[ServicePort], imports: &[Import]) -> bool {
    let held: BTreeSet<(&str, NonZeroU16)> = network
        .services
        .iter()
        .filter(|service| service.source.is_none())
        .flat_map(|service| {
            service
                .ports
                .iter()
                .map(|port| (service.name.as_str(), *port))
        })
        .collect();
    let wanted: BTreeSet<(&str, NonZeroU16)> = provided
        .iter()
        .map(|port| (port.service.as_str(), port.port))
        .collect();
    let held_imports: BTreeSet<&Import> = network
        .services
        .iter()
        .filter_map(|service| service.source.as_ref().map(|source| &source.import))
        .collect();
    held == wanted && held_imports == imports.iter().collect()
}

// The instance's network, if it has one.
pub(crate) async fn find_network(client: &Client) -> Result<Option<Network>> {
    let selector: Selector = NETWORK.parse()?;
    let found: Option<Inspection> = client.find(&route::network(&selector)).await?;
    Ok(found.map(|found| found.network))
}

// The copy's network, with the services of `source` at the same addresses.
pub(crate) async fn like_network(client: &Client, source: &Network) -> Result<Network> {
    if let Some(network) = find_network(client).await? {
        return Ok(network);
    }

    let request = CreateRequest {
        request_id: RequestId::new(),
        spec: NetworkSpec::like(NETWORK.parse()?, source),
    };
    Ok(client.post(route::NETWORKS, &request).await?)
}
