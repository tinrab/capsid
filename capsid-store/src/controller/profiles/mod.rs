use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::profile::{self, MAX_PROFILES, Profile, ProfileUpdate};
use rusqlite::{Connection, params};

use crate::controller::ControllerStore;

const BY_NAME: &str = "SELECT record FROM profiles WHERE name = ?1";

const LIST: &str = "SELECT record FROM profiles ORDER BY name";

const PUT: &str = "
    INSERT INTO profiles (name, record) VALUES (?1, ?2)
    ON CONFLICT(name) DO UPDATE SET record = excluded.record";

const DELETE: &str = "DELETE FROM profiles WHERE name = ?1";

const COUNT: &str = "SELECT COUNT(*) FROM profiles";

const IN_USE: &str =
    "SELECT EXISTS(SELECT 1 FROM projects WHERE json_extract(record, '$.profile') = ?1)";

// A stored profile, or a built-in one as Capsid ships it; `default` is stored
// once a provider changes it.
pub(crate) fn get(connection: &Connection, name: &str) -> Result<Option<Profile>> {
    if name == profile::UNRESTRICTED {
        return Ok(Some(Profile::unrestricted()));
    }

    let stored: Option<Profile> = records::get(connection, BY_NAME, [name])?;
    Ok(stored.or_else(|| (name == profile::DEFAULT).then(Profile::built_in_default)))
}

pub(crate) fn find(connection: &Connection, name: &str) -> Result<Profile> {
    get(connection, name)?.ok_or_else(|| StoreError::not_found(Resource::Profile, name))
}

impl ControllerStore {
    pub fn find_profile(&self, name: &str) -> Result<Profile> {
        find(&self.connection, name)
    }

    pub fn list_profiles(&self) -> Result<Vec<Profile>> {
        let mut profiles: Vec<Profile> = records::list(&self.connection, LIST, [])?;
        if !profiles
            .iter()
            .any(|stored| stored.name == profile::DEFAULT)
        {
            profiles.push(Profile::built_in_default());
        }

        profiles.push(Profile::unrestricted());
        profiles.sort_by(|first, second| first.name.cmp(&second.name));
        Ok(profiles)
    }

    // Changes a profile, or creates it from `default` as Capsid ships it.
    // Every project that names it gets the change at once.
    pub fn put_profile(&mut self, name: &str, update: &ProfileUpdate) -> Result<Profile> {
        if name == profile::UNRESTRICTED {
            return Err(StoreError::conflict(format!(
                "{name} is a built-in profile and cannot change"
            )));
        }

        let tx = self.connection.write()?;
        let mut profile = match get(&tx, name)? {
            Some(profile) => profile,
            None => {
                records::ensure_capacity(
                    &tx,
                    COUNT,
                    [],
                    MAX_PROFILES,
                    StoreError::quota_exceeded(format!(
                        "the cluster holds its maximum of {MAX_PROFILES} profiles"
                    )),
                )?;
                Profile::named(name)
            }
        };
        update.apply(&mut profile)?;
        tx.prepare_cached(PUT)?
            .execute(params![profile.name, records::encode(&profile)?])?;
        tx.commit()?;
        Ok(profile)
    }

    pub fn remove_profile(&mut self, name: &str) -> Result<Profile> {
        if name == profile::DEFAULT || name == profile::UNRESTRICTED {
            return Err(StoreError::conflict(format!(
                "{name} is a built-in profile and cannot be removed"
            )));
        }

        let tx = self.connection.write()?;
        let profile = find(&tx, name)?;
        if records::exists(&tx, IN_USE, [name])? {
            return Err(StoreError::conflict(format!(
                "projects still use profile {name}; give them another profile first"
            )));
        }

        tx.prepare_cached(DELETE)?.execute([name])?;
        tx.commit()?;
        Ok(profile)
    }
}
