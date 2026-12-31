use capsid_attempt::private_network::Context;
use capsid_egress::dns::Zone;
use capsid_model::private_network::{of_first_replica, of_holder};

// A service that the instance may not call has no address, and its name
// doesn't leave the host either. Service names are labels, so `ORDINAL.SERVICE`
// and `holder.SERVICE` name no other service.
pub fn zone(context: Option<&Context>) -> Zone {
    let mut zone = Zone::default();
    let Some(context) = context else {
        return zone;
    };
    for service in &context.network.services {
        let name = service.name.as_str();
        zone.own(name);
        let ports: Vec<u16> = context
            .attachment
            .allow
            .iter()
            .filter(|permission| permission.service == service.name)
            .map(|permission| permission.port.get())
            .collect();
        if ports.is_empty() {
            continue;
        }

        zone.add_address(name, service.address);
        zone.add_numbered(name, of_first_replica(service.address));
        if service.holder.is_some() {
            zone.add_address(&format!("holder.{name}"), of_holder(service.address));
        }

        let record = format!("_{name}._tcp.{name}");
        for port in ports {
            zone.add_port(&record, name, port);
        }
    }
    zone
}
