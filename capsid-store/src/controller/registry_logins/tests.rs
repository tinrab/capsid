use capsid_core::{Category, testing::Result};
use capsid_model::{RequestId, time::UnixMillis};

use super::*;
use crate::testing;

fn login(registry: &str) -> Result<Valid<RegistryLogin>> {
    Ok(Valid::create(RegistryLogin {
        registry: registry.to_owned(),
        username: "robot".to_owned(),
        secret: "registry".to_owned(),
    })?)
}

#[test]
fn test_a_project_keeps_a_limited_number_of_logins_and_can_change_each() -> Result {
    let (mut store, keyring, _) = testing::keyed_project()?;
    let first = login("r0.example")?;
    let refused = store.put_registry_login(&first);
    assert!(refused.is_err_and(|error| error.to_string().contains("secret registry")));

    store.put_secret(
        RequestId::new(),
        &keyring,
        "registry",
        None,
        b"password",
        UnixMillis::from_ms(1),
    )?;
    for number in 0..MAX_REGISTRY_LOGINS {
        store.put_registry_login(&login(&format!("r{number}.example"))?)?;
    }

    let refused = store.put_registry_login(&login("more.example")?);
    assert_eq!(
        refused.map_err(|error| error.category()),
        Err(Category::QuotaExceeded)
    );
    store.put_registry_login(&first)?;
    assert_eq!(
        store.remove_registry_login("r0.example")?,
        login("r0.example")?.into_inner()
    );
    assert!(matches!(
        store.remove_registry_login("r0.example"),
        Err(ref error) if error.is_not_found()
    ));
    store.put_registry_login(&login("more.example")?)?;
    Ok(())
}
