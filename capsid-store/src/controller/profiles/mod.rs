use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    ProjectId,
    profile::{self, Ceiling, MAX_PROFILES, Profile, ProfileList, ProfileUpdate},
    project::Limit,
};
use rusqlite::{Connection, params};

use crate::controller::{ControllerStore, projects};

const BY_NAME: &str = "SELECT record FROM profiles WHERE owner = ?1 AND name = ?2";

const LIST: &str = "SELECT record FROM profiles WHERE owner = ?1 ORDER BY name";

const PUT: &str = "
    INSERT INTO profiles (owner, name, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(owner, name) DO UPDATE SET record = excluded.record";

const DELETE: &str = "DELETE FROM profiles WHERE owner = ?1 AND name = ?2";

const DELETE_OWNED: &str = "DELETE FROM profiles WHERE owner = ?1";

const COUNT: &str = "SELECT COUNT(*) FROM profiles WHERE owner = ?1";

const IN_USE: &str = "
    SELECT EXISTS(SELECT 1 FROM projects
        WHERE parent = ?1 AND json_extract(record, '$.profile') = ?2)";

const USERS: &str = "
    SELECT json_extract(record, '$.profile'), COUNT(*) FROM projects
    WHERE parent = ?1 AND json_extract(record, '$.profile') IS NOT NULL GROUP BY 1";

// The `owner` column: a project's ID, or empty for the cluster.
fn column(owner: Option<ProjectId>) -> String {
    owner.map(|owner| owner.to_string()).unwrap_or_default()
}

// A stored profile, or for the cluster a built-in one as Capsid ships it;
// `default` is stored once a provider changes it.
pub(crate) fn get(
    connection: &Connection,
    owner: Option<ProjectId>,
    name: &str,
) -> Result<Option<Profile>> {
    if owner.is_none() && name == profile::UNRESTRICTED {
        return Ok(Some(Profile::unrestricted()));
    }

    let stored: Option<Profile> = records::get(connection, BY_NAME, params![column(owner), name])?;
    Ok(stored
        .or_else(|| (owner.is_none() && name == profile::DEFAULT).then(Profile::built_in_default)))
}

pub(crate) fn find(
    connection: &Connection,
    owner: Option<ProjectId>,
    name: &str,
) -> Result<Profile> {
    get(connection, owner, name)?.ok_or_else(|| StoreError::not_found(Resource::Profile, name))
}

pub(crate) fn remove_owned(connection: &Connection, owner: ProjectId) -> Result<()> {
    connection
        .prepare_cached(DELETE_OWNED)?
        .execute([owner.to_string()])?;
    Ok(())
}

// Refuses a profile of `owner` that gives more than the owner has.
fn check_within(connection: &Connection, owner: ProjectId, profile: &Profile) -> Result<()> {
    let terms = projects::terms(connection, owner)?;
    for limit in Limit::ALL {
        if let (Some(value), Some(maximum)) = (profile.quota.get(limit), terms.limit(limit))
            && value > maximum
        {
            return Err(StoreError::invalid(format!(
                "profile {} gives {value} {}, more than project {}'s {maximum}",
                profile.name,
                limit.unit(),
                terms.project
            )));
        }
    }

    for ceiling in Ceiling::ALL {
        let maximum = terms.ceiling(ceiling);
        if let Some(value) = profile.ceilings.get(ceiling)
            && value > maximum
        {
            return Err(StoreError::invalid(format!(
                "profile {} sets {ceiling} to {value}, above project {}'s ceiling {maximum}",
                profile.name, terms.project
            )));
        }
    }
    Ok(())
}

impl ControllerStore {
    pub fn find_profile(&self, owner: Option<ProjectId>, name: &str) -> Result<Profile> {
        find(&self.connection, owner, name)
    }

    // The profiles a project, or the cluster, gives its children, and how
    // many children name each.
    pub fn list_profiles(&self, owner: Option<ProjectId>) -> Result<ProfileList> {
        let mut profiles: Vec<Profile> = records::list(&self.connection, LIST, [column(owner)])?;
        if owner.is_none() {
            if !profiles
                .iter()
                .any(|stored| stored.name == profile::DEFAULT)
            {
                profiles.push(Profile::built_in_default());
            }

            profiles.push(Profile::unrestricted());
        }

        profiles.sort_by(|first, second| first.name.cmp(&second.name));
        let counted: Vec<(String, i64)> = self
            .connection
            .prepare_cached(USERS)?
            .query_map([column(owner)], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let projects = counted
            .into_iter()
            .map(|(name, count)| Ok((name, records::unsigned(count)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        Ok(ProfileList { profiles, projects })
    }

    // Changes a profile, or creates it from `default` as Capsid ships it.
    // Every project that names it gets the change at once.
    pub fn put_profile(
        &mut self,
        owner: Option<ProjectId>,
        name: &str,
        update: &ProfileUpdate,
    ) -> Result<Profile> {
        if owner.is_none() && name == profile::UNRESTRICTED {
            return Err(StoreError::conflict(format!(
                "{name} is a built-in profile and cannot change"
            )));
        }

        let tx = self.connection.write()?;
        let mut profile = match get(&tx, owner, name)? {
            Some(profile) => profile,
            None => {
                records::ensure_capacity(
                    &tx,
                    COUNT,
                    [column(owner)],
                    MAX_PROFILES,
                    StoreError::quota_exceeded(format!(
                        "a project or the cluster holds at most {MAX_PROFILES} profiles"
                    )),
                )?;
                Profile {
                    owner,
                    ..Profile::named(name)
                }
            }
        };
        update.apply(&mut profile)?;
        if let Some(owner) = owner {
            check_within(&tx, owner, &profile)?;
        }

        tx.prepare_cached(PUT)?.execute(params![
            column(owner),
            profile.name,
            records::encode(&profile)?
        ])?;
        tx.commit()?;
        Ok(profile)
    }

    pub fn remove_profile(&mut self, owner: Option<ProjectId>, name: &str) -> Result<Profile> {
        if owner.is_none() && (name == profile::DEFAULT || name == profile::UNRESTRICTED) {
            return Err(StoreError::conflict(format!(
                "{name} is a built-in profile and cannot be removed"
            )));
        }

        let tx = self.connection.write()?;
        let profile = find(&tx, owner, name)?;
        if records::exists(&tx, IN_USE, params![column(owner), name])? {
            return Err(StoreError::conflict(format!(
                "projects still use profile {name}; give them another profile first"
            )));
        }

        tx.prepare_cached(DELETE)?
            .execute(params![column(owner), name])?;
        tx.commit()?;
        Ok(profile)
    }
}
