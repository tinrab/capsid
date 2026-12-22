use capsid_core::{Category, testing::Result};
use capsid_model::{
    InstanceSpec, RequestId, Valid,
    ca::{Access, AuthoritySpec, Binding, Kind, SignRequest},
    time::UnixMillis,
};
use capsid_protocol::identity::{CertificateFile, Delivery, IssueRequest};
use capsid_store::testing::{new_instance, spec};

use super::World;
use crate::{CaOperation, GuestOperation, GuestReply};

fn world() -> Result<World> {
    World::create(|store, keyring| {
        for name in ["internal", "partners", "files", "hidden"] {
            let spec = AuthoritySpec {
                name: name.parse()?,
                kind: Kind::Tls,
                domains: vec![format!("{name}.acme.example")],
                principals: Vec::new(),
                default_lifetime_ms: None,
                max_lifetime_ms: None,
            };
            store.create_ca(keyring, Valid::create(spec)?, UnixMillis::now())?;
        }
        let ca = vec![
            Binding {
                name: "internal".parse()?,
                access: Access::Issue,
            },
            Binding {
                name: "partners".parse()?,
                access: Access::Trust,
            },
        ];
        let identity = Delivery {
            certificates: vec![CertificateFile {
                name: "web".to_owned(),
                ca: "files".to_owned(),
                names: vec!["web.files.acme.example".to_owned()],
                lifetime_seconds: None,
            }],
            ..Delivery::default()
        };
        Ok(new_instance(
            RequestId::new(),
            InstanceSpec {
                ca,
                identity,
                ..spec("agent")
            },
        ))
    })
}

fn on(name: &str, operation: CaOperation) -> Result<GuestOperation> {
    Ok(GuestOperation::Ca {
        name: name.parse()?,
        operation,
    })
}

fn issue(names: &[&str]) -> CaOperation {
    CaOperation::Issue(IssueRequest {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
        ..IssueRequest::default()
    })
}

#[test]
fn test_a_guest_issues_from_the_authorities_its_launch_binds_or_delivers() -> Result {
    let mut world = world()?;
    let GuestReply::Issued(issued) =
        world.execute(on("internal", issue(&["api.internal.acme.example"]))?)?
    else {
        return Err("expected a certificate".into());
    };
    assert!(issued.key.is_some());

    let GuestReply::Bundle(bundle) = world.execute(on("partners", CaOperation::Bundle)?)? else {
        return Err("expected a bundle".into());
    };
    assert!(bundle.bundle.starts_with("-----BEGIN CERTIFICATE-----"));
    assert_eq!(
        world.refusal(on("partners", issue(&["api.partners.acme.example"]))?)?,
        Category::PermissionDenied
    );
    let host = CaOperation::SignHost(SignRequest::default());
    assert_eq!(
        world.refusal(on("partners", host)?)?,
        Category::PermissionDenied
    );

    assert!(matches!(
        world.execute(on("files", issue(&["web.files.acme.example"]))?)?,
        GuestReply::Issued(_)
    ));
    assert_eq!(
        world.refusal(on("files", issue(&["other.files.acme.example"]))?)?,
        Category::PermissionDenied
    );
    assert_eq!(
        world.refusal(on("hidden", CaOperation::Bundle)?)?,
        Category::PermissionDenied
    );
    Ok(())
}
