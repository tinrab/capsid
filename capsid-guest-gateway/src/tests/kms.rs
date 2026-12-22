use capsid_core::{Category, testing::Result};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{
    Instance, InstanceSpec, RequestId, Valid,
    kms::{Access, Answer, Binding, KeySpec, KeyType, Operation},
    time::UnixMillis,
};
use capsid_store::{
    ControllerStore,
    testing::{keyring, new_instance, node, spec, store},
};

use crate::{GuestCall, GuestOperation, execute};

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
        for name in ["orders", "audit", "hidden"] {
            let spec = KeySpec {
                name: name.parse()?,
                key_type: KeyType::Aes256Gcm,
                rotate_every_ms: None,
            };
            store.create_kms_key(&keyring, Valid::create(spec)?, UnixMillis::now())?;
        }
        let kms = vec![
            Binding {
                name: "orders".parse()?,
                access: Access::All,
            },
            Binding {
                name: "audit".parse()?,
                access: Access::Encrypt,
            },
        ];
        let guest = store
            .create_instance(new_instance(
                RequestId::new(),
                InstanceSpec {
                    kms,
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

    fn call(&mut self, name: &str, operation: Operation) -> capsid_error::Result<Answer> {
        let call = GuestCall {
            instance: self.guest.id,
            attempt: self.guest.attempt,
            script: None,
            operation: GuestOperation::Kms {
                name: name.parse()?,
                operation,
            },
        };
        let reply = execute(
            &self.root,
            &mut self.store,
            &self.keyring,
            node(),
            &call,
            UnixMillis::now(),
        )?;
        reply.try_into()
    }

    fn encrypt(&mut self, name: &str) -> Result<String> {
        let operation = Operation::Encrypt {
            plaintext: b"order 7".to_vec(),
            context: b"orders".to_vec(),
        };
        match self.call(name, operation)? {
            Answer::Ciphertext { ciphertext } => Ok(ciphertext),
            answer => Err(format!("expected a ciphertext, got {answer:?}").into()),
        }
    }

    fn refusal(&mut self, name: &str, operation: Operation) -> Result<Category> {
        match self.call(name, operation) {
            Ok(answer) => Err(format!("the call succeeded with {answer:?}").into()),
            Err(error) => Ok(error.category()),
        }
    }
}

fn decrypt(ciphertext: String) -> Operation {
    Operation::Decrypt {
        ciphertext,
        context: b"orders".to_vec(),
    }
}

#[test]
fn test_a_guest_uses_only_the_kms_keys_its_launch_binds_within_their_access() -> Result {
    let mut world = World::create()?;
    let ciphertext = world.encrypt("orders")?;
    assert_eq!(
        world.call("orders", decrypt(ciphertext))?,
        Answer::Plaintext {
            plaintext: b"order 7".to_vec()
        }
    );

    let audit = world.encrypt("audit")?;
    assert_eq!(
        world.refusal("audit", decrypt(audit))?,
        Category::PermissionDenied
    );
    assert_eq!(
        world.refusal(
            "audit",
            Operation::Sign {
                message: Vec::new()
            }
        )?,
        Category::PermissionDenied
    );
    assert_eq!(
        world.refusal(
            "hidden",
            Operation::DataKey {
                context: Vec::new()
            }
        )?,
        Category::PermissionDenied
    );
    Ok(())
}
