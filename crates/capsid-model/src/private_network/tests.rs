use capsid_core::testing::Result;

use super::*;
use crate::testing::valid_name;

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
        project: None,
        instance: "tools".parse()?,
        workload: None,
    };
    let web = Identity {
        project: None,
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
