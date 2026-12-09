use std::collections::BTreeMap;

use capsid_core::units::MINUTE_MS;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_host::secret::Keyring;
use capsid_model::{
    AttemptId, ProjectId, RequestId, ScriptId, Valid,
    project::{Limit, Overrun},
    script::{
        self, CronClaim, HostScript, HostView, Inspection, LoadedVersion, MAX_VERSIONS,
        MeterReport, Module, Script, ScriptState, Spec, Version, VersionState,
    },
    time::UnixMillis,
    usage::{MILLI, Meter, RETENTION_MS, hour_of},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, metering,
        projects::{self, quota},
    },
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::Scope,
};

const INSERT_SCRIPT: &str =
    "INSERT INTO scripts (id, project, name, state, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const UPDATE_SCRIPT: &str = "UPDATE scripts SET name = ?2, state = ?3, record = ?4 WHERE id = ?1";

const SCRIPTS: &str = "
    SELECT record FROM scripts
    WHERE state <> 'removed'
        AND (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))
    ORDER BY name";

const INSERT_VERSION: &str = "
    INSERT INTO script_versions (script, id, number, state, record, modules)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const UPDATE_VERSION: &str =
    "UPDATE script_versions SET state = ?3, record = ?4 WHERE script = ?1 AND id = ?2";

const VERSIONS: &str = "SELECT record FROM script_versions WHERE script = ?1 ORDER BY number";

const VERSION: &str = "SELECT record FROM script_versions WHERE script = ?1 AND id = ?2";

const VERSION_MODULES: &str = "SELECT modules FROM script_versions WHERE script = ?1 AND id = ?2";

// A version of a live script in the project, by its digest.
const PROJECT_VERSION: &str = "
    SELECT v.script FROM script_versions v JOIN scripts s ON s.id = v.script
    WHERE v.id = ?1 AND s.project = ?2 AND s.state <> 'removed'";

const DROP_VERSION: &str = "DELETE FROM script_versions WHERE script = ?1 AND id = ?2";

const DROP_VERSIONS: &str = "DELETE FROM script_versions WHERE script = ?1";

const REPORTED: &str = "SELECT sequence FROM script_meter_reports WHERE attempt = ?1";

const PUT_REPORTED: &str = "
    INSERT INTO script_meter_reports (attempt, sequence, reported_at) VALUES (?1, ?2, ?3)
    ON CONFLICT(attempt) DO UPDATE
    SET sequence = excluded.sequence, reported_at = excluded.reported_at";

const PRUNE_REPORTED: &str = "DELETE FROM script_meter_reports WHERE reported_at < ?1";

// How far in the future a cron claim may be, for a script host's clock that
// runs ahead of the controller's.
const CLAIM_SKEW_MS: u64 = MINUTE_MS;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    script: ScriptId,

    version: ContentDigest,

    input: String,
}

impl Named for Script {
    type Id = ScriptId;

    const RESOURCE: Resource = Resource::Script;

    const BY_ID: &'static str = "
        SELECT record FROM scripts
        WHERE id = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";

    const BY_NAME: &'static str = "
        SELECT record FROM scripts
        WHERE name = ?1
            AND (?2 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?2))";
}

fn save(connection: &Connection, script: &Script) -> Result<()> {
    let live = script.state != ScriptState::Removed;
    records::update(
        connection,
        UPDATE_SCRIPT,
        params![
            script.id,
            live.then_some(&script.name),
            script.state.as_str(),
            records::encode(script)?
        ],
        Resource::Script,
        script.id,
    )
}

fn save_version(connection: &Connection, version: &Version) -> Result<()> {
    records::update(
        connection,
        UPDATE_VERSION,
        params![
            version.script,
            version.id,
            version.state.as_str(),
            records::encode(version)?
        ],
        Resource::Script,
        version.id.clone(),
    )
}

fn versions(connection: &Connection, script: ScriptId) -> Result<Vec<Version>> {
    records::list(connection, VERSIONS, [script])
}

fn find_version(connection: &Connection, script: ScriptId, id: &ContentDigest) -> Result<Version> {
    records::find(
        connection,
        VERSION,
        params![script, id],
        Resource::Script,
        id.clone(),
    )
}

// The live script in the project that holds version `id`.
fn version_owner(
    connection: &Connection,
    project: ProjectId,
    id: &ContentDigest,
) -> Result<Script> {
    let script: ScriptId = records::value(connection, PROJECT_VERSION, params![id, project])?
        .ok_or_else(|| StoreError::missing(Resource::Script, format!("version {id}")))?;
    named::find_id(connection, &script)
}

// Makes `version` the one requests reach, and starts its crons at `now`, so
// a new version never runs the slots before it.
fn activate(script: &mut Script, version: &Version, now: UnixMillis) {
    script.active = Some(version.id.clone());
    script.cron_slots = vec![now; version.spec.crons.len()];
}

// Drops the oldest versions past `MAX_VERSIONS`, never the active one.
fn prune(connection: &Connection, script: &Script) -> Result<()> {
    let all = versions(connection, script.id)?;
    let excess = all.len().saturating_sub(MAX_VERSIONS);
    for version in all
        .iter()
        .filter(|version| script.active.as_ref() != Some(&version.id))
        .take(excess)
    {
        records::execute(connection, DROP_VERSION, params![script.id, version.id])?;
    }
    Ok(())
}

// A retry sends the same modules in the same order, so the receipt keys on
// them as sent, before validation sorts them.
fn deploy_input(spec: &Spec, modules: &[Module]) -> Result<String> {
    records::encode(&(&spec.name, script::version_digest(spec, modules)?))
}

fn replayed(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    input: &str,
) -> Result<Option<Version>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Script,
        request,
        |old: Receipt| (old.input == input).then_some((old.script, old.version)),
    )?
    .map(|(script, version)| find_version(connection, script, &version))
    .transpose()
}

impl ControllerStore {
    pub fn list_scripts(&self) -> Result<Vec<Script>> {
        records::list(&self.connection, SCRIPTS, [self.scope.glob()])
    }

    pub fn find_script(&self, target: impl Into<Target<ScriptId>>) -> Result<Script> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn inspect_script(&self, target: impl Into<Target<ScriptId>>) -> Result<Inspection> {
        let script = self.find_script(target)?;
        let versions = versions(&self.connection, script.id)?;
        Ok(Inspection { script, versions })
    }

    // A new version of the script named in `spec`, which a script host loads
    // before requests reach it; the script is made on its first deploy. A
    // deploy of a version the script already has returns that version, and
    // activates it when it is ready.
    pub fn replay_script_deploy(
        &self,
        request: RequestId,
        spec: &Spec,
        modules: &[Module],
    ) -> Result<Option<Version>> {
        let input = deploy_input(spec, modules)?;
        replayed(&self.connection, self.scope, request, &input)
    }

    pub fn deploy_script(
        &mut self,
        request: RequestId,
        spec: Valid<Spec>,
        modules: Vec<Module>,
        now: UnixMillis,
    ) -> Result<Version> {
        let project = self.project();
        let spec = spec.into_inner();
        let input = deploy_input(&spec, &modules)?;
        let modules = script::canonical_modules(&spec, modules)?;
        let id = script::version_digest(&spec, &modules)?;
        let tx = self.connection.write()?;
        if let Some(version) = replayed(&tx, self.scope, request, &input)? {
            return Ok(version);
        }

        let name = Target::Name(spec.name.as_str().to_owned());
        let existing: Option<Script> = named::get_named(&tx, Scope::Project(project), &name)?;
        let mut script = match existing {
            Some(script) => script,
            None => {
                quota::admit_record(&tx, self.home, project, Limit::Scripts)?;
                let script = Script {
                    created_by: self.actor.clone(),
                    id: ScriptId::new(),
                    project,
                    name: spec.name.clone(),
                    active: None,
                    next_version: 1,
                    cron_slots: Vec::new(),
                    state: ScriptState::Active,
                    created_at: now,
                };
                records::execute(
                    &tx,
                    INSERT_SCRIPT,
                    params![
                        script.id,
                        project,
                        script.name,
                        script.state.as_str(),
                        records::encode(&script)?
                    ],
                )?;
                script
            }
        };

        let version = match records::get::<Version>(&tx, VERSION, params![script.id, id])? {
            Some(mut version) => {
                match version.state {
                    // A failed load may have been the host's; try again.
                    VersionState::Failed => {
                        version.state = VersionState::Validating;
                        version.error = None;
                        save_version(&tx, &version)?;
                    }
                    VersionState::Ready if script.active.as_ref() != Some(&version.id) => {
                        activate(&mut script, &version, now);
                        save(&tx, &script)?;
                    }
                    VersionState::Ready | VersionState::Validating => {}
                }
                version
            }
            None => {
                let limits = spec.limits.resolve(&projects::terms(&tx, project)?)?;
                let version = Version {
                    id,
                    script: script.id,
                    number: script.next_version,
                    spec,
                    limits,
                    modules: script::manifest(&modules),
                    state: VersionState::Validating,
                    error: None,
                    created_at: now,
                };
                records::execute(
                    &tx,
                    INSERT_VERSION,
                    params![
                        script.id,
                        version.id,
                        version.number,
                        version.state.as_str(),
                        records::encode(&version)?,
                        records::encode(&modules)?
                    ],
                )?;
                script.next_version += 1;
                save(&tx, &script)?;
                prune(&tx, &script)?;
                version
            }
        };
        let receipt = Receipt {
            script: script.id,
            version: version.id.clone(),
            input,
        };
        receipts::insert(&tx, self.scope, RequestKind::Script, request, &receipt)?;
        tx.commit()?;
        Ok(version)
    }

    // Makes an earlier ready version the one requests reach: the numbered one,
    // or else the latest ready version before the active one.
    pub fn rollback_script(
        &mut self,
        target: &str,
        version: Option<u64>,
        now: UnixMillis,
    ) -> Result<Script> {
        let tx = self.connection.write()?;
        let mut script: Script = named::find_named(&tx, self.scope, Target::parse(target))?;
        let all = versions(&tx, script.id)?;
        let active = all
            .iter()
            .find(|candidate| script.active.as_ref() == Some(&candidate.id))
            .map(|candidate| candidate.number);
        let chosen = match version {
            Some(number) => all
                .iter()
                .find(|candidate| candidate.number == number)
                .ok_or_else(|| {
                    StoreError::missing(Resource::Script, format!("{target} version {number}"))
                })?,
            None => all
                .iter()
                .rev()
                .find(|candidate| {
                    candidate.state == VersionState::Ready
                        && active.is_some_and(|active| candidate.number < active)
                })
                .ok_or_else(|| {
                    StoreError::conflict("the script has no ready version before the active one")
                })?,
        };
        if chosen.state != VersionState::Ready {
            return Err(StoreError::conflict(
                "only a version a script host loaded can be activated",
            ));
        }

        if script.active.as_ref() != Some(&chosen.id) {
            activate(&mut script, chosen, now);
            save(&tx, &script)?;
        }

        tx.commit()?;
        Ok(script)
    }

    pub fn remove_script(&mut self, target: &str) -> Result<Script> {
        let tx = self.connection.write()?;
        let mut script: Script = named::find_named(&tx, self.scope, Target::parse(target))?;
        if script.state != ScriptState::Removed {
            script.state = ScriptState::Removed;
            script.active = None;
            save(&tx, &script)?;
            records::execute(&tx, DROP_VERSIONS, [script.id])?;
        }

        tx.commit()?;
        Ok(script)
    }

    // What a script host of the project routes and runs, and why it refuses
    // invocations while a budget on a script meter is used up.
    pub fn script_host_view(&self) -> Result<HostView> {
        let project = self.project();
        let terms = projects::terms(&self.connection, project)?;
        let mut view = Vec::new();
        for script in self.list_scripts()? {
            let all = versions(&self.connection, script.id)?;
            let active = all
                .iter()
                .find(|version| script.active.as_ref() == Some(&version.id));
            view.push(HostScript {
                name: script.name.clone(),
                active: script.active.clone(),
                routes: active
                    .map(|version| version.spec.routes.clone())
                    .unwrap_or_default(),
                crons: active
                    .map(|version| version.spec.crons.clone())
                    .unwrap_or_default(),
                cron_slots: script.cron_slots.clone(),
                validating: all
                    .iter()
                    .filter(|version| version.state == VersionState::Validating)
                    .map(|version| version.id.clone())
                    .collect(),
                limits: active.map(|version| version.limits.within(&terms)),
            });
        }

        let refused = quota::spent(&self.connection, &terms, Overrun::Refuse, |_, meter| {
            meter.is_script()
        })?;
        Ok(HostView {
            scripts: view,
            refused,
        })
    }

    // Adds what a script host's invocations used to the usage buckets of the
    // hour it reported in. A report whose sequence number the attempt
    // already sent was counted then.
    pub fn report_script_meters(
        &mut self,
        attempt: AttemptId,
        report: &MeterReport,
        now: UnixMillis,
    ) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        let last: Option<u64> = records::value(&tx, REPORTED, [attempt])?;
        if last.is_some_and(|last| last >= report.sequence) {
            return Ok(());
        }

        let hour = hour_of(now);
        for meter in &report.scripts {
            let target = Target::Name(meter.script.as_str().to_owned());
            // A script removed since its invocations ran is not billed.
            let Some(script) = named::get_named::<Script>(&tx, Scope::Project(project), &target)?
            else {
                continue;
            };
            let resource = format!("script/{}", script.id);
            let name = format!("script/{}", script.name);
            for (kind, amount) in [
                (Meter::ScriptInvocations, meter.invocations),
                (Meter::ScriptCpuMs, meter.cpu_ms),
            ] {
                if amount > 0 {
                    metering::add(
                        &tx,
                        hour,
                        project,
                        kind,
                        &resource,
                        &name,
                        amount.saturating_mul(MILLI),
                    )?;
                }
            }
        }

        records::execute(&tx, PUT_REPORTED, params![attempt, report.sequence, now])?;
        let expired = UnixMillis::from_ms(now.as_ms().saturating_sub(RETENTION_MS));
        records::execute(&tx, PRUNE_REPORTED, [expired])?;
        tx.commit()?;
        Ok(())
    }

    // A version of a script in the project, with its vars and secrets.
    pub fn load_script_version(
        &self,
        keyring: &Keyring,
        id: ContentDigest,
    ) -> Result<LoadedVersion> {
        let project = self.project();
        let script = version_owner(&self.connection, project, &id)?;
        let version = find_version(&self.connection, script.id, &id)?;
        let encoded: String =
            records::value(&self.connection, VERSION_MODULES, params![script.id, id])?
                .ok_or_else(|| StoreError::missing(Resource::Script, id.to_string()))?;
        let modules: Vec<Module> = records::decode(&encoded)?;
        let mut env: BTreeMap<String, String> = self
            .secret_values(keyring, project, &version.spec.secrets, &version.spec.vars)?
            .expose()
            .clone();
        env.extend(version.spec.vars.clone());
        Ok(LoadedVersion {
            id,
            script: script.name,
            main: version.spec.main,
            modules,
            env,
            limits: version
                .limits
                .within(&projects::terms(&self.connection, project)?),
        })
    }

    // A script host's report on loading a version: it is ready, and active
    // when it is newer than the active one, or it failed with `error`.
    pub fn observe_script_version(
        &mut self,
        id: ContentDigest,
        error: Option<String>,
        now: UnixMillis,
    ) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        let mut script = version_owner(&tx, project, &id)?;
        let mut version = find_version(&tx, script.id, &id)?;
        if version.state != VersionState::Validating {
            return Ok(());
        }

        match error {
            Some(error) => {
                version.state = VersionState::Failed;
                version.error = Some(error);
            }
            None => {
                version.state = VersionState::Ready;
                let newer = match &script.active {
                    None => true,
                    Some(active) => find_version(&tx, script.id, active)?.number < version.number,
                };
                if newer {
                    activate(&mut script, &version, now);
                    save(&tx, &script)?;
                }
            }
        }

        save_version(&tx, &version)?;
        tx.commit()?;
        Ok(())
    }

    // Claims one slot of a script's cron for the calling script host; a slot
    // runs once, on the host that claims it first.
    pub fn claim_script_cron(
        &mut self,
        target: &str,
        claim: &CronClaim,
        now: UnixMillis,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut script: Script = named::find_named(&tx, self.scope, Target::parse(target))?;
        if claim.slot.as_ms() > now.as_ms().saturating_add(CLAIM_SKEW_MS) {
            return Err(StoreError::invalid("a cron slot cannot be in the future"));
        }

        let Some(last) = script.cron_slots.get_mut(claim.cron) else {
            return Ok(false);
        };
        if claim.slot <= *last {
            return Ok(false);
        }

        *last = claim.slot;
        save(&tx, &script)?;
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
