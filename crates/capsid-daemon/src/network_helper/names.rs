use capsid_attempt::private_network::Context;
use capsid_egress::dns::Zone;

// A service that the instance may not call has no address, and its name
// doesn't leave the host either. Service names are labels, so `ORDINAL.SERVICE`
// and `holder.SERVICE` name no other service.
pub(crate) fn zone(context: Option<&Context>) -> Zone {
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
        for (ordinal, address) in service.ordinals.iter().enumerate() {
            zone.add_address(&format!("{ordinal}.{name}"), *address);
        }

        if let Some(holder) = &service.holder {
            zone.add_address(&format!("holder.{name}"), holder.address);
        }

        // `_SERVICE._tcp.SERVICE` lists each allowed port, at the service name
        // or at each ordinal name.
        let record = format!("_{name}._tcp.{name}");
        for port in ports {
            if service.ordinals.is_empty() {
                zone.add_port(&record, name, port);
            }

            for ordinal in 0..service.ordinals.len() {
                zone.add_port(&record, &format!("{ordinal}.{name}"), port);
            }
        }
    }
    zone
}
