use capsid_core::testing::Result;

use super::*;
use crate::{Resources, RunSpec, testing::valid_name};

#[test]
fn test_rejects_ambiguous_names_ports_and_duplicates() -> Result {
    for bad in [
        "",
        "DB",
        "a.b",
        "-db",
        "db-",
        "a_b",
        "a\0b",
        "localhost",
        "123",
        "00000000-0000-0000-0000-000000000001",
    ] {
        assert!(bad.parse::<DnsLabel>().is_err(), "{bad:?}");
    }
    for bad in ["db", "db:0", "db:65536", "db:-1", "db:+1", "db:1:2"] {
        assert!(bad.parse::<ServicePort>().is_err(), "{bad}");
    }
    let port: ServicePort = "db:5432".parse()?;
    assert_eq!(serde_json::to_string(&port)?, "\"db:5432\"");
    assert!(
        NetworkSpec {
            name: "app".parse()?,
            services: vec![port.clone(), port],
            ordinals: Default::default(),
            holders: Default::default(),
            addresses: Default::default(),
            imports: Default::default(),
        }
        .validate()
        .is_err()
    );
    Ok(())
}

#[test]
fn test_ordinal_names_need_a_declared_service_and_a_bounded_count() -> Result {
    let spec = |ordinals: &str| -> Result<NetworkSpec> {
        let names: OrdinalNames = ordinals.parse()?;
        Ok(NetworkSpec {
            name: "app".parse()?,
            services: vec!["db:5432".parse()?],
            ordinals: [(names.service, names.count)].into(),
            holders: Default::default(),
            addresses: Default::default(),
            imports: Default::default(),
        })
    };
    spec("db=3")?.validate()?;
    assert!(spec("cache=3")?.validate().is_err());
    assert!(spec("db=0")?.validate().is_err());
    assert!(spec("db=17")?.validate().is_err());
    assert!("db".parse::<OrdinalNames>().is_err());

    let service = Service {
        id: ServiceId::new(),
        name: "db".parse()?,
        address: Ipv4Addr::new(198, 19, 0, 1),
        ports: vec![5432.try_into()?],
        ordinals: vec![Ipv4Addr::new(198, 19, 0, 2), Ipv4Addr::new(198, 19, 0, 3)],
        holder: None,
        source: None,
    };
    assert_eq!(
        service.addressed(Ipv4Addr::new(198, 19, 0, 1)),
        Some(Addressed::Service)
    );
    assert_eq!(
        service.addressed(Ipv4Addr::new(198, 19, 0, 3)),
        Some(Addressed::Ordinal(1))
    );
    assert_eq!(service.addressed(Ipv4Addr::new(198, 19, 0, 4)), None);
    Ok(())
}

#[test]
fn test_holder_names_need_a_declared_service_and_an_address_of_their_own() -> Result {
    let names: HolderName = "db=orders".parse()?;
    assert!("db".parse::<HolderName>().is_err());
    assert!("db=Not A Name".parse::<HolderName>().is_err());
    let mut spec = NetworkSpec {
        name: "app".parse()?,
        services: vec!["db:5432".parse()?],
        ordinals: Default::default(),
        holders: [(names.service.clone(), names.ledger)].into(),
        addresses: Default::default(),
        imports: Default::default(),
    };
    spec.validate()?;
    let mut addresses = ServiceAddresses {
        address: Ipv4Addr::new(198, 19, 0, 1),
        ordinals: vec![],
        holder: None,
    };
    spec.addresses
        .insert(names.service.clone(), addresses.clone());
    assert!(spec.validate().is_err());
    addresses.holder = Some(Ipv4Addr::new(198, 19, 0, 1));
    spec.addresses
        .insert(names.service.clone(), addresses.clone());
    assert!(spec.validate().is_err());
    addresses.holder = Some(Ipv4Addr::new(198, 19, 0, 2));
    spec.addresses.insert(names.service, addresses);
    spec.validate()?;
    spec.holders = [("cache".parse()?, "orders".parse()?)].into();
    assert!(spec.validate().is_err());

    let ledger = LedgerId::new();
    let service = Service {
        id: ServiceId::new(),
        name: "db".parse()?,
        address: Ipv4Addr::new(198, 19, 0, 1),
        ports: vec![5432.try_into()?],
        ordinals: vec![Ipv4Addr::new(198, 19, 0, 2)],
        holder: Some(ServiceHolder {
            address: Ipv4Addr::new(198, 19, 0, 3),
            ledger,
        }),
        source: None,
    };
    assert_eq!(
        service.addressed(Ipv4Addr::new(198, 19, 0, 3)),
        Some(Addressed::Holder(ledger))
    );
    assert_eq!(service.addresses().count(), 3);
    Ok(())
}

#[test]
fn test_membership_does_not_imply_access_and_network_identity_is_fixed() -> Result {
    let id = NetworkId::new();
    let service = Service {
        id: ServiceId::new(),
        name: "db".parse()?,
        address: Ipv4Addr::new(198, 19, 0, 1),
        ports: vec![5432.try_into()?],
        ordinals: vec![],
        holder: None,
        source: None,
    };
    let network = Network {
        project: ProjectId::DEFAULT,
        id,
        name: "app".parse()?,
        services: vec![service],
        shared: BTreeSet::new(),
    };
    let mut attachment = Attachment {
        network: id,
        provide: vec![],
        allow: vec![],
        callers: vec![],
        http: Vec::new(),
    };
    network.validate_attachment(&attachment)?;
    assert_eq!(attachment.allow, [] as [ServicePort; 0]);
    attachment.allow.push("db:5433".parse()?);
    assert!(network.validate_attachment(&attachment).is_err());
    attachment.allow.clear();
    attachment.network = NetworkId::new();
    assert!(network.validate_attachment(&attachment).is_err());
    Ok(())
}

#[test]
fn test_callers_name_a_workload_or_an_instance_of_a_providing_attachment() -> Result {
    let caller: Caller = "workload/web".parse()?;
    assert_eq!(serde_json::to_string(&caller)?, "\"workload/web\"");
    for bad in ["web", "service/web", "workload/", "workload/a b"] {
        assert!(bad.parse::<Caller>().is_err(), "{bad}");
    }

    let mut attachment = Attachment {
        network: NetworkId::new(),
        provide: vec![],
        allow: vec![],
        callers: vec![caller.clone()],
        http: Vec::new(),
    };
    assert!(attachment.validate().is_err());
    attachment.provide.push("db:5432".parse()?);
    attachment.validate()?;
    attachment.callers.push(caller);
    assert!(attachment.validate().is_err());
    attachment.callers = vec!["instance/tools".parse()?];
    let tools = Identity {
        instance: "tools".parse()?,
        workload: None,
    };
    let web = Identity {
        instance: "web-1".parse()?,
        workload: Some(valid_name("web")),
    };
    assert!(attachment.admits(&tools));
    assert!(!attachment.admits(&web));
    attachment.callers.push("workload/web".parse()?);
    assert!(attachment.admits(&web));
    attachment.callers.clear();
    assert!(attachment.admits(&web));
    Ok(())
}

#[test]
fn test_published_and_provided_ports_share_one_limit() -> Result {
    let mut run: RunSpec = serde_json::from_value(serde_json::json!({
        "name": "ports",
        "image": "hello",
        "resources": Resources::default(),
        "private_network": { "network": NetworkId::new(), "provide": ["db:5432"] },
    }))?;
    run.launch.published_ports = (1..=16)
        .map(|n| format!("{}:{}", 10000 + n, 20000 + n).parse())
        .collect::<Result<_, _>>()?;
    assert!(run.validate().is_err());

    run.launch.published_ports[0].guest_port = 5432.try_into()?;
    run.validate()?;
    let ports = tcp_ports(
        &run.launch.published_ports,
        &run.launch.exposed_ports,
        run.launch.private_network.as_ref(),
    )?;
    assert_eq!(ports.len(), 16);
    Ok(())
}

#[test]
fn test_a_launch_names_its_network_by_id_or_name() -> Result {
    let id = NetworkId::new();
    assert_eq!(
        id.to_string().parse::<NetworkTarget>()?,
        NetworkTarget::Id(id)
    );
    let name = NetworkTarget::Name("store".parse()?);
    assert_eq!("store".parse::<NetworkTarget>()?, name);
    assert_eq!(serde_json::to_string(&name)?, "\"store\"");
    assert!("Not A Name".parse::<NetworkTarget>().is_err());

    let mut run: RunSpec = serde_json::from_value(serde_json::json!({
        "name": "kv",
        "image": "hello",
        "resources": Resources::default(),
        "private_network": { "network": "store", "provide": ["kv:8080"] },
    }))?;
    run.validate()?;
    // Only an ID says which network an instance is on.
    assert!(run.launch.private_attachment().is_err());
    let attachment = run.launch.private_network.as_mut().ok_or("no attachment")?;
    attachment.network = NetworkTarget::Id(id);
    let attachment = run.launch.private_attachment()?.ok_or("no attachment")?;
    assert_eq!(attachment.network, id);
    Ok(())
}
