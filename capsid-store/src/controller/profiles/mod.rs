use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    Name, ProjectId,
    profile::{self, Ceiling, MAX_PROFILES, Profile, ProfileList, ProfileUpdate},
    project::Limit,
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    projects::{self, owner_column, quota},
};

const PROFILE_BY_NAME: &str = "SELECT record FROM profiles WHERE owner = ?1 AND name = ?2";

const LIST_PROFILES: &str = "SELECT record FROM profiles WHERE owner = ?1 ORDER BY name";

const PUT_PROFILE: &str = "
    INSERT INTO profiles (owner, name, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(owner, name) DO UPDATE SET record = excluded.record";

const DELETE_PROFILE: &str = "DELETE FROM profiles WHERE owner = ?1 AND name = ?2";

const DELETE_PROFILES_BY_OWNER: &str = "DELETE FROM profiles WHERE owner = ?1";

const COUNT_PROFILES: &str = "SELECT COUNT(*) FROM profiles WHERE owner = ?1";

const PROFILE_IN_USE: &str = "
    SELECT EXISTS(SELECT 1 FROM projects
        WHERE parent = ?1 AND json_extract(record, '$.profile') = ?2)";

const COUNT_PROFILE_USERS: &str = "
    SELECT json_extract(record, '$.profile'), COUNT(*) FROM projects
    WHERE parent = ?1 AND json_extract(record, '$.profile') IS NOT NULL GROUP BY 1";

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

    let stored: Option<Profile> = records::get(
        connection,
        PROFILE_BY_NAME,
        params![owner_column(owner), name],
    )?;
    Ok(stored
        .or_else(|| (owner.is_none() && name == profile::DEFAULT).then(Profile::built_in_default)))
}

pub(crate) fn find(
    connection: &Connection,
    owner: Option<ProjectId>,
    name: &str,
) -> Result<Profile> {
    get(connection, owner, name)?.ok_or_else(|| StoreError::missing(Resource::Profile, name))
}

pub(crate) fn remove_owned(connection: &Connection, owner: ProjectId) -> Result<()> {
    records::execute(
        connection,
        DELETE_PROFILES_BY_OWNER,
        [owner_column(Some(owner))],
    )?;
    Ok(())
}

// Refuses a profile of `owner` that gives more than the owner has.
fn check_within(connection: &Connection, owner: ProjectId, profile: &Profile) -> Result<()> {
    let terms = projects::terms(connection, owner)?;
    for &limit in Limit::ALL {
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

    for &ceiling in Ceiling::ALL {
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
        let tx = self.connection.snapshot()?;
        let mut profiles: Vec<Profile> = records::list(&tx, LIST_PROFILES, [owner_column(owner)])?;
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
        let projects = records::rows(&tx, COUNT_PROFILE_USERS, [owner_column(owner)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
        })?;
        Ok(ProfileList {
            profiles,
            projects: projects.into_iter().collect(),
        })
    }

    // Changes a profile, or creates it from `default` as Capsid ships it.
    // Every project that names it gets the change at once.
    pub fn put_profile(
        &mut self,
        owner: Option<ProjectId>,
        name: &Name,
        update: &ProfileUpdate,
    ) -> Result<Profile> {
        if owner.is_none() && *name == profile::UNRESTRICTED {
            return Err(StoreError::conflict(format!(
                "{name} is a built-in profile and cannot change"
            )));
        }

        let tx = self.connection.write()?;
        let mut profile = if let Some(profile) = get(&tx, owner, name.as_str())? {
            profile
        } else {
            match owner {
                Some(owner) => quota::admit_counted(
                    &tx,
                    self.home,
                    owner,
                    COUNT_PROFILES,
                    MAX_PROFILES,
                    "profiles",
                )?,
                None => records::ensure_capacity(
                    &tx,
                    COUNT_PROFILES,
                    [owner_column(None)],
                    MAX_PROFILES,
                    || {
                        StoreError::quota_exceeded(format!(
                            "the cluster has at most {MAX_PROFILES} profiles"
                        ))
                    },
                )?,
            }

            Profile {
                owner,
                ..Profile::named(name.clone())
            }
        };
        update.apply(&mut profile)?;
        if let Some(owner) = owner {
            check_within(&tx, owner, &profile)?;
        }

        records::execute(
            &tx,
            PUT_PROFILE,
            params![
                owner_column(owner),
                profile.name,
                records::encode(&profile)?
            ],
        )?;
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
        if records::exists(&tx, PROFILE_IN_USE, params![owner_column(owner), name])? {
            return Err(StoreError::conflict(format!(
                "projects still use profile {name}; give them another profile first"
            )));
        }

        records::execute(&tx, DELETE_PROFILE, params![owner_column(owner), name])?;
        tx.commit()?;
        Ok(profile)
    }
}
