use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_host::secret::{Context, Keyring};
use capsid_model::{
    Name, SharedAddressId, Valid,
    edge::addresses::{BgpPassword, MAX_ADDRESSES, PutAddressRequest, SharedAddress, Sharing},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::controller::ControllerStore;

const LIST_ADDRESSES: &str = "SELECT record FROM shared_addresses ORDER BY name";

const ADDRESS_BY_ID: &str = "SELECT record FROM shared_addresses WHERE id = ?1";

const ADDRESS_BY_NAME: &str = "SELECT record FROM shared_addresses WHERE name = ?1";

const COUNT_ADDRESSES: &str = "SELECT COUNT(*) FROM shared_addresses";

const PUT_ADDRESS: &str = "
    INSERT INTO shared_addresses (id, name, record, envelope) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record, envelope = excluded.envelope";

const PASSWORD_BY_ID: &str = "SELECT envelope FROM shared_addresses WHERE id = ?1";

const DELETE_ADDRESS: &str = "DELETE FROM shared_addresses WHERE id = ?1";

// The addresses are the cluster's, so their table has no project to look in.
fn get(connection: &Connection, target: &Target<SharedAddressId>) -> Result<Option<SharedAddress>> {
    match target {
        Target::Id(id) => records::get(connection, ADDRESS_BY_ID, [id]),
        Target::Name(name) => records::get(connection, ADDRESS_BY_NAME, [name]),
    }
}

fn find(connection: &Connection, target: &Target<SharedAddressId>) -> Result<SharedAddress> {
    get(connection, target)?
        .ok_or_else(|| StoreError::missing(Resource::SharedAddress, target.to_string()))
}

// Two edges announce one address by BGP to different routers, and two groups
// of hosts hold different floating addresses.
fn check_conflicts(connection: &Connection, name: &Name, wanted: &PutAddressRequest) -> Result<()> {
    for other in records::list::<SharedAddress>(connection, LIST_ADDRESSES, [])? {
        if other.name == *name {
            continue;
        }

        let both_bgp = matches!(
            (&wanted.spec.sharing, &other.spec.sharing),
            (Sharing::Bgp(_), Sharing::Bgp(_))
        );
        if wanted.spec.address == other.spec.address && !both_bgp {
            return Err(StoreError::conflict(format!(
                "{} is the address of {} already, and only addresses shared by BGP may repeat",
                wanted.spec.address, other.name
            )));
        }

        if let (Sharing::Floating(wanted), Sharing::Floating(held)) =
            (&wanted.spec.sharing, &other.spec.sharing)
            && wanted.router_id == held.router_id
        {
            return Err(StoreError::conflict(format!(
                "the router ID {} belongs to {} already",
                held.router_id, other.name
            )));
        }
    }
    Ok(())
}

impl ControllerStore {
    // Replaces the whole record, so an address put without a password has none.
    pub fn put_address(
        &mut self,
        keyring: &Keyring,
        name: &Name,
        wanted: Valid<PutAddressRequest>,
        now: UnixMillis,
    ) -> Result<SharedAddress> {
        let epoch = self.authority_epoch().uuid();
        let tx = self.connection.write()?;
        check_conflicts(&tx, name, &wanted)?;
        let held = get(&tx, &Target::Name(name.to_string()))?;
        if held.is_none() {
            records::ensure_capacity(&tx, COUNT_ADDRESSES, [], MAX_ADDRESSES, || {
                StoreError::quota_exceeded(format!(
                    "a cluster has at most {MAX_ADDRESSES} shared addresses"
                ))
            })?;
        }

        let PutAddressRequest { spec, password } = wanted.into_inner();
        let address = SharedAddress {
            id: held
                .as_ref()
                .map_or_else(SharedAddressId::new, |held| held.id),
            name: name.clone(),
            spec,
            has_password: password.is_some(),
            created_at: held.map_or(now, |held| held.created_at),
        };
        let envelope = password
            .map(|password| -> Result<Vec<u8>> {
                let context = Context::bgp_password(epoch, address.id)?;
                Ok(keyring
                    .root()?
                    .seal(context, password.as_str().as_bytes())?)
            })
            .transpose()?;
        records::execute(
            &tx,
            PUT_ADDRESS,
            params![
                address.id,
                address.name,
                records::encode(&address)?,
                envelope
            ],
        )?;
        tx.commit()?;
        Ok(address)
    }

    pub fn list_addresses(&self) -> Result<Vec<SharedAddress>> {
        records::list(&self.connection, LIST_ADDRESSES, [])
    }

    pub fn find_address(
        &self,
        target: impl Into<Target<SharedAddressId>>,
    ) -> Result<SharedAddress> {
        find(&self.connection, &target.into())
    }

    pub fn remove_address(
        &mut self,
        target: impl Into<Target<SharedAddressId>>,
    ) -> Result<SharedAddress> {
        let tx = self.connection.write()?;
        let address = find(&tx, &target.into())?;
        records::execute(&tx, DELETE_ADDRESS, [address.id])?;
        tx.commit()?;
        Ok(address)
    }

    // Fails while the keyring is sealed.
    pub fn bgp_password(
        &self,
        keyring: &Keyring,
        address: SharedAddressId,
    ) -> Result<Option<BgpPassword>> {
        let envelope =
            records::value::<Option<Vec<u8>>>(&self.connection, PASSWORD_BY_ID, [address])?;
        let Some(envelope) = envelope.flatten() else {
            return Ok(None);
        };
        let corrupt = || StoreError::corrupt("a shared address's sealed BGP password is corrupt");
        let context = Context::bgp_password(self.authority_epoch().uuid(), address)?;
        let password = keyring
            .root()?
            .open(context, &envelope)
            .map_err(|error| corrupt().with_source(error))?;
        let password = String::from_utf8(password.expose().to_vec())
            .map_err(|error| corrupt().with_source(error))?;
        Ok(Some(BgpPassword::create(password)?))
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::{Category, testing::Result};
    use capsid_model::edge::addresses::AddressSpec;

    use super::*;
    use crate::testing;

    const NOW: UnixMillis = UnixMillis::from_ms(1_000);

    fn bgp(address: &str, password: Option<&str>) -> Result<Valid<PutAddressRequest>> {
        let spec: AddressSpec = serde_json::from_value(serde_json::json!({
            "address": address,
            "bgp": {"asn": 65512, "peers": [{"address": "gateway", "asn": 65512}]},
        }))?;
        Ok(Valid::create(PutAddressRequest {
            spec,
            password: password.map(BgpPassword::create).transpose()?,
        })?)
    }

    fn floating(address: &str, router_id: u8) -> Result<Valid<PutAddressRequest>> {
        let spec: AddressSpec = serde_json::from_value(serde_json::json!({
            "address": address,
            "floating": {"router_id": router_id},
        }))?;
        Ok(Valid::create(PutAddressRequest {
            spec,
            password: None,
        })?)
    }

    #[test]
    fn test_a_password_is_sealed_and_replaced_with_its_record() -> Result {
        let mut store = testing::store()?;
        let keyring = testing::keyring(&mut store)?;
        let name: Name = "web".parse()?;
        let first =
            store.put_address(&keyring, &name, bgp("203.0.113.10", Some("hunter2"))?, NOW)?;
        assert!(first.has_password);
        assert!(!serde_json::to_string(&store.list_addresses()?)?.contains("hunter2"));
        assert_eq!(
            store.bgp_password(&keyring, first.id)?,
            Some(BgpPassword::create("hunter2")?)
        );
        let sealed = store.bgp_password(&Keyring::default(), first.id);
        assert_eq!(
            sealed.map_err(|error| error.category()).err(),
            Some(Category::Busy)
        );

        let second = store.put_address(&keyring, &name, bgp("203.0.113.11", None)?, NOW)?;
        assert_eq!(second.id, first.id);
        assert!(!second.has_password);
        assert_eq!(store.bgp_password(&keyring, first.id)?, None);
        assert_eq!(store.find_address(first.id)?, second);
        store.remove_address("web")?;
        assert_eq!(store.list_addresses()?, []);
        Ok(())
    }

    #[test]
    fn test_only_addresses_shared_by_bgp_repeat() -> Result {
        let mut store = testing::store()?;
        let keyring = testing::keyring(&mut store)?;
        let mut put = |name: &str, wanted| -> Result<Option<Category>> {
            let put = store.put_address(&keyring, &name.parse()?, wanted, NOW);
            Ok(put.map_err(|error| error.category()).err())
        };
        assert_eq!(put("ams", bgp("203.0.113.10", None)?)?, None);
        assert_eq!(put("nyc", bgp("203.0.113.10", None)?)?, None);
        assert_eq!(
            put("rack", floating("203.0.113.10", 51)?)?,
            Some(Category::Conflict)
        );
        assert_eq!(put("rack", floating("192.168.1.50", 51)?)?, None);
        assert_eq!(put("rack", floating("192.168.1.51", 51)?)?, None);
        assert_eq!(
            put("other", floating("192.168.1.52", 51)?)?,
            Some(Category::Conflict)
        );
        for index in 3..MAX_ADDRESSES {
            assert_eq!(
                put(
                    &format!("a{index}"),
                    bgp(&format!("203.0.113.{index}"), None)?
                )?,
                None
            );
        }
        assert_eq!(
            put("last", bgp("203.0.113.200", None)?)?,
            Some(Category::QuotaExceeded)
        );
        Ok(())
    }
}
