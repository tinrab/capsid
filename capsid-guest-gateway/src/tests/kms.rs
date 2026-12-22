use capsid_core::{Category, testing::Result};
use capsid_model::{
    InstanceSpec, RequestId, Valid,
    kms::{Access, Answer, Binding, KeySpec, KeyType, Operation},
    time::UnixMillis,
};
use capsid_store::testing::{new_instance, spec};

use super::World;
use crate::GuestOperation;

fn world() -> Result<World> {
    World::create(|store, keyring| {
        for name in ["orders", "audit", "hidden"] {
            let spec = KeySpec {
                name: name.parse()?,
                key_type: KeyType::Aes256Gcm,
                rotate_every_ms: None,
            };
            store.create_kms_key(keyring, Valid::create(spec)?, UnixMillis::now())?;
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
        Ok(new_instance(
            RequestId::new(),
            InstanceSpec {
                kms,
                ..spec("agent")
            },
        ))
    })
}

fn on(name: &str, operation: Operation) -> Result<GuestOperation> {
    Ok(GuestOperation::Kms {
        name: name.parse()?,
        operation,
    })
}

fn encrypt(world: &mut World, name: &str) -> Result<String> {
    let operation = Operation::Encrypt {
        plaintext: b"order 7".to_vec(),
        context: b"orders".to_vec(),
    };
    match Answer::try_from(world.execute(on(name, operation)?)?)? {
        Answer::Ciphertext { ciphertext } => Ok(ciphertext),
        answer => Err(format!("expected a ciphertext, got {answer:?}").into()),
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
    let mut world = world()?;
    let ciphertext = encrypt(&mut world, "orders")?;
    assert_eq!(
        Answer::try_from(world.execute(on("orders", decrypt(ciphertext))?)?)?,
        Answer::Plaintext {
            plaintext: b"order 7".to_vec()
        }
    );

    let audit = encrypt(&mut world, "audit")?;
    assert_eq!(
        world.refusal(on("audit", decrypt(audit))?)?,
        Category::PermissionDenied
    );
    assert_eq!(
        world.refusal(on(
            "audit",
            Operation::Sign {
                message: Vec::new()
            }
        )?)?,
        Category::PermissionDenied
    );
    assert_eq!(
        world.refusal(on(
            "hidden",
            Operation::DataKey {
                context: Vec::new()
            }
        )?)?,
        Category::PermissionDenied
    );
    Ok(())
}
