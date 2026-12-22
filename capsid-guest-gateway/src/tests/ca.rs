use capsid_core::{Category, testing::Result};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    Instance, InstanceSpec, RequestId, Valid,
    ca::{Access, AuthoritySpec, Binding, Kind, SignRequest},
    time::UnixMillis,
};
use capsid_protocol::identity::{CertificateFile, Delivery, IssueRequest};
use capsid_store::{
    ControllerStore,
    testing::{keyring, new_instance, node, spec, store},
};

use crate::{CaOperation, GuestCall, GuestOperation, GuestReply, execute};

struct World {
    _root: tempfile::TempDir,

    root: StateRoot,

    store: ControllerStore,

    keyring: Keyring,

    guest: Instance,
}

impl World {
    fn create() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let mut store = store()?;
        let keyring = keyring(&mut store)?;
        for name in ["internal", "partners", "files", "hidden"] {
            let spec = AuthoritySpec {
                name: name.parse()?,
                kind: Kind::Tls,
                domains: vec![format!("{name}.acme.example")],
                principals: Vec::new(),
                default_lifetime_ms: None,
                max_lifetime_ms: None,
            };
            store.create_ca(&keyring, Valid::create(spec)?, UnixMillis::now())?;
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
        let guest = store
            .create_instance(new_instance(
                RequestId::new(),
                InstanceSpec {
                    ca,
                    identity,
                    ..spec("agent")
                },
            ))?
            .instance;
        Ok(Self {
            root: StateRoot::new(directory.path()),
            _root: directory,
            store,
            keyring,
            guest,
        })
    }

    fn call(&mut self, name: &str, operation: CaOperation) -> capsid_error::Result<GuestReply> {
        let call = GuestCall {
            instance: self.guest.id,
            attempt: self.guest.attempt,
            script: None,
            operation: GuestOperation::Ca {
                name: name.parse()?,
                operation,
            },
        };
        execute(
            &self.root,
            &mut self.store,
            &self.keyring,
            node(),
            &call,
            UnixMillis::now(),
        )
    }

    fn refusal(&mut self, name: &str, operation: CaOperation) -> Result<Category> {
        match self.call(name, operation) {
            Ok(_) => Err("the call succeeded".into()),
            Err(error) => Ok(error.category()),
        }
    }
}

fn issue(names: &[&str]) -> CaOperation {
    CaOperation::Issue(IssueRequest {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
        ..IssueRequest::default()
    })
}

#[test]
fn test_a_guest_issues_from_the_authorities_its_launch_binds_or_delivers() -> Result {
    let mut world = World::create()?;
    let GuestReply::Issued(issued) =
        world.call("internal", issue(&["api.internal.acme.example"]))?
    else {
        return Err("expected a certificate".into());
    };
    assert!(issued.key.is_some());

    let GuestReply::Bundle(bundle) = world.call("partners", CaOperation::Bundle)? else {
        return Err("expected a bundle".into());
    };
    assert!(bundle.bundle.starts_with("-----BEGIN CERTIFICATE-----"));
    assert_eq!(
        world.refusal("partners", issue(&["api.partners.acme.example"]))?,
        Category::PermissionDenied
    );
    let host = CaOperation::SignHost(SignRequest::default());
    assert_eq!(world.refusal("partners", host)?, Category::PermissionDenied);

    assert!(matches!(
        world.call("files", issue(&["web.files.acme.example"]))?,
        GuestReply::Issued(_)
    ));
    assert_eq!(
        world.refusal("files", issue(&["other.files.acme.example"]))?,
        Category::PermissionDenied
    );
    assert_eq!(
        world.refusal("hidden", CaOperation::Bundle)?,
        Category::PermissionDenied
    );
    Ok(())
}
