mod hosts;

use std::collections::BTreeMap;

use capsid_core::units::MINUTE_MS;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_host::secret::Keyring;
use capsid_model::{
    AttemptId, ProjectId, RequestId, ScriptId, SecretReference, Valid,
    access::Subject,
    bucket::Bucket,
    ca::Authority,
    cluster::Labels,
    event::{Detail, Kind as EventKind},
    kms::KmsKey,
    project::{Limit, Overrun},
    script::{
        self, CronClaim, Delivery, DurableBinding, EVENT_LEASE_MS, EventClaim, EventLease,
        HostScript, HostView, Inspection, LoadedVersion, MAX_VERSIONS, MeterReport, Module, Script,
        ScriptState, Spec, Version, VersionState,
    },
    time::UnixMillis,
    usage::{MILLI, Meter},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, access, durables, events, functions, kinds, ledgers,
        metering::{self, Ledger, Owner},
        projects::{self, quota},
        secrets,
    },
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
};

pub use self::hosts::HostChange;
pub(crate) use self::hosts::{
    LIST_NODE_HOST_PROJECTS, get_project_host, list_host_instances, refuse_managed, refuse_name,
};

const INSERT_SCRIPT: &str =
    "INSERT INTO scripts (id, project, name, state, record) VALUES (?1, ?2, ?3, ?4, ?5)";

const UPDATE_SCRIPT: &str = "UPDATE scripts SET name = ?2, state = ?3, record = ?4 WHERE id = ?1";

const LIST_SCRIPTS: &str = concat!(
    "
    SELECT record FROM scripts
    WHERE state <> 'removed'
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY name"
);

const INSERT_VERSION: &str = "
    INSERT INTO script_versions (script, id, number, state, record, modules)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

const UPDATE_VERSION: &str =
    "UPDATE script_versions SET state = ?3, record = ?4 WHERE script = ?1 AND id = ?2";

const LIST_VERSIONS: &str = "SELECT record FROM script_versions WHERE script = ?1 ORDER BY number";

const VERSION_BY_ID: &str = "SELECT record FROM script_versions WHERE script = ?1 AND id = ?2";

const MODULES_BY_VERSION: &str =
    "SELECT modules FROM script_versions WHERE script = ?1 AND id = ?2";

// The live script in the project that has a version, by the version's digest.
const SCRIPT_BY_VERSION: &str = "
    SELECT v.script FROM script_versions v JOIN scripts s ON s.id = v.script
    WHERE v.id = ?1 AND s.project = ?2 AND s.state <> 'removed'";

const DELETE_VERSION: &str = "DELETE FROM script_versions WHERE script = ?1 AND id = ?2";

const DELETE_VERSIONS: &str = "DELETE FROM script_versions WHERE script = ?1";

// How far in the future a cron claim may be, for a script host's clock that
// runs ahead of the controller's.
const CLAIM_SKEW_MS: u64 = MINUTE_MS;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Receipt {
    Deploy {
        script: ScriptId,
        version: ContentDigest,
        input: String,
    },
    Rollback {
        target: String,
        script: ScriptId,
        version: Option<u64>,
    },
}

named::named!(Script {
    id: ScriptId,
    resource: Script,
    table: "scripts"
});

// What a deploy of a version carried.
#[derive(Debug, Clone)]
pub struct ScriptSource {
    pub spec: Spec,

    pub modules: Vec<Module>,
}

// A version as its events show it, in the project of its script.
struct Deployed<'a> {
    project: ProjectId,

    version: &'a Version,
}

impl events::Evented for Deployed<'_> {
    const KIND: EventKind = EventKind::ScriptVersion;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.version.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.version.spec.name.to_string())
    }

    fn state(&self) -> String {
        self.version.state.to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        events::new_reason(
            before.and_then(|before| before.version.error.as_ref()),
            after.version.error.as_ref(),
        )
        .into_iter()
        .collect()
    }
}

fn update_script(connection: &Connection, script: &Script) -> Result<()> {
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

fn insert_version(
    connection: &Connection,
    script: &Script,
    version: &Version,
    modules: &[Module],
    now: UnixMillis,
) -> Result<()> {
    records::execute(
        connection,
        INSERT_VERSION,
        params![
            script.id,
            version.id,
            version.number,
            version.state.as_str(),
            records::encode(version)?,
            records::encode(modules)?
        ],
    )?;
    let deployed = Deployed {
        project: script.project,
        version,
    };
    events::record(connection, None, &deployed, now)
}

fn update_version(
    connection: &Connection,
    script: &Script,
    version: &Version,
    now: UnixMillis,
) -> Result<()> {
    let before = find_version(connection, script.id, &version.id)?;
    records::update(
        connection,
        UPDATE_VERSION,
        params![
            version.script,
            version.id,
            version.state.as_str(),
            records::encode(version)?
        ],
        Resource::ScriptVersion,
        version.id.clone(),
    )?;
    let deployed = |version| Deployed {
        project: script.project,
        version,
    };
    events::record(
        connection,
        Some(&deployed(&before)),
        &deployed(version),
        now,
    )
}

fn list_versions(connection: &Connection, script: ScriptId) -> Result<Vec<Version>> {
    records::list(connection, LIST_VERSIONS, [script])
}

fn find_version(connection: &Connection, script: ScriptId, id: &ContentDigest) -> Result<Version> {
    records::find(
        connection,
        VERSION_BY_ID,
        params![script, id],
        Resource::ScriptVersion,
        id.clone(),
    )
}

fn find_modules(
    connection: &Connection,
    script: ScriptId,
    id: &ContentDigest,
) -> Result<Vec<Module>> {
    let encoded: String = records::value(connection, MODULES_BY_VERSION, params![script, id])?
        .ok_or_else(|| StoreError::missing(Resource::ScriptVersion, id.to_string()))?;
    records::decode(&encoded)
}

// What the build of a version is a digest of.
#[derive(Serialize)]
struct Build<'a> {
    version: &'a ContentDigest,

    secrets: Vec<SecretReference>,
}

fn build(connection: &Connection, project: ProjectId, version: &Version) -> Result<ContentDigest> {
    let build = Build {
        version: &version.id,
        secrets: secrets::revisions(connection, project, &version.spec.secrets)?,
    };
    Ok(ContentDigest::of(records::encode(&build)?.as_bytes()))
}

// The live script in the project that holds version `id`.
fn find_version_owner(
    connection: &Connection,
    project: ProjectId,
    id: &ContentDigest,
) -> Result<Script> {
    let script: ScriptId = records::value(connection, SCRIPT_BY_VERSION, params![id, project])?
        .ok_or_else(|| StoreError::missing(Resource::ScriptVersion, id.to_string()))?;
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
    let all = list_versions(connection, script.id)?;
    let excess = all.len().saturating_sub(MAX_VERSIONS);
    for version in all
        .iter()
        .filter(|version| script.active.as_ref() != Some(&version.id))
        .take(excess)
    {
        records::execute(connection, DELETE_VERSION, params![script.id, version.id])?;
    }
    Ok(())
}

// The durable classes a version binds in `env`, each backed by a script.
fn bound_classes(
    connection: &Connection,
    project: ProjectId,
    spec: &Spec,
) -> Result<BTreeMap<String, DurableBinding>> {
    spec.durables
        .iter()
        .map(|(binding, class)| {
            let found = durables::bound_class(connection, project, &spec.name, class)?;
            Ok((
                binding.clone(),
                DurableBinding {
                    class: found.spec.name.clone(),
                    id: found.id,
                    shards: found.spec.shard_count(),
                },
            ))
        })
        .collect()
}

// The buckets a version binds must exist when it deploys.
fn bound_buckets(connection: &Connection, project: ProjectId, spec: &Spec) -> Result<()> {
    for bucket in spec.buckets.values() {
        let _: Bucket = named::find_named(connection, Scope::Project(project), bucket.as_str())?;
    }
    Ok(())
}

fn pin_ledgers(connection: &Connection, project: ProjectId, spec: &mut Spec) -> Result<()> {
    let mut bindings: Vec<_> = spec.ledgers.values().cloned().collect();
    ledgers::pin(connection, project, &mut bindings)?;
    for (binding, pinned) in spec.ledgers.values_mut().zip(bindings) {
        *binding = pinned;
    }
    Ok(())
}

// The KMS keys a version binds must exist when it deploys.
fn bound_kms_keys(connection: &Connection, project: ProjectId, spec: &Spec) -> Result<()> {
    for binding in spec.kms.values() {
        named::find_named::<KmsKey>(connection, Scope::Project(project), binding.name.as_str())?;
    }
    Ok(())
}

// The certificate authorities a version binds must exist when it deploys.
fn bound_authorities(connection: &Connection, project: ProjectId, spec: &Spec) -> Result<()> {
    for binding in spec.ca.values() {
        named::find_named::<Authority>(connection, Scope::Project(project), binding.name.as_str())?;
    }
    Ok(())
}

// The functions a version binds must be callable from its project when it
// deploys.
fn bound_functions(connection: &Connection, project: ProjectId, spec: &Spec) -> Result<()> {
    for function in spec.functions.values() {
        functions::find_callable(connection, Scope::Project(project), function.as_str())?;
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
        |old: Receipt| match old {
            Receipt::Deploy {
                script,
                version,
                input: original,
            } if original == input => Some((script, version)),
            _ => None,
        },
    )?
    .map(|(script, version)| find_version(connection, script, &version))
    .transpose()
}

impl ControllerStore {
    pub fn list_scripts(&self) -> Result<Vec<Script>> {
        records::list(&self.connection, LIST_SCRIPTS, [self.scope.glob()])
    }

    pub fn find_script(&self, target: impl Into<Target<ScriptId>>) -> Result<Script> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn inspect_script(&self, target: impl Into<Target<ScriptId>>) -> Result<Inspection> {
        let tx = self.connection.snapshot()?;
        let script: Script = named::find_named(&tx, self.scope, target)?;
        let versions = list_versions(&tx, script.id)?;
        Ok(Inspection { script, versions })
    }

    // The numbered version, or else the active one.
    pub fn script_source(
        &self,
        target: impl Into<Target<ScriptId>>,
        number: Option<u64>,
    ) -> Result<ScriptSource> {
        let target = target.into();
        let tx = self.connection.snapshot()?;
        let script: Script = named::find_named(&tx, self.scope, &target)?;
        let version = list_versions(&tx, script.id)?
            .into_iter()
            .find(|candidate| match number {
                Some(number) => candidate.number == number,
                None => script.active.as_ref() == Some(&candidate.id),
            })
            .ok_or_else(|| {
                StoreError::missing(
                    Resource::Script,
                    match number {
                        Some(number) => format!("{target} version {number}"),
                        None => format!("{target} active version"),
                    },
                )
            })?;
        let modules = find_modules(&tx, script.id, &version.id)?;
        Ok(ScriptSource {
            spec: version.spec,
            modules,
        })
    }

    pub fn replay_script_deploy(
        &self,
        request: RequestId,
        spec: &Spec,
        modules: &[Module],
    ) -> Result<Option<Version>> {
        let input = deploy_input(spec, modules)?;
        replayed(&self.connection, self.scope, request, &input)
    }

    // A new version of the script named in `spec`, which a script host loads
    // before requests reach it; the script is made on its first deploy. A
    // deploy of a version the script already has returns that version, and
    // activates it when it is ready.
    pub fn deploy_script(
        &mut self,
        request: RequestId,
        spec: Valid<Spec>,
        modules: Vec<Module>,
        now: UnixMillis,
    ) -> Result<Version> {
        let project = self.project();
        let mut spec = spec.into_inner();
        let input = deploy_input(&spec, &modules)?;
        let modules = script::canonical_modules(&spec, modules)?;
        let tx = self.connection.write()?;
        if let Some(version) = replayed(&tx, self.scope, request, &input)? {
            return Ok(version);
        }

        // The version names the ledgers it binds by ID, so a ledger made again
        // under the name is another version's.
        pin_ledgers(&tx, project, &mut spec)?;
        let id = script::version_digest(&spec, &modules)?;
        bound_classes(&tx, project, &spec)?;
        bound_buckets(&tx, project, &spec)?;
        bound_kms_keys(&tx, project, &spec)?;
        bound_authorities(&tx, project, &spec)?;
        bound_functions(&tx, project, &spec)?;
        let existing: Option<Script> = named::get_in(&tx, project, &spec.name)?;
        let mut script = if let Some(script) = existing {
            script
        } else {
            quota::admit_record(&tx, self.home, project, Limit::Scripts)?;
            let script = Script {
                created_by: self.actor.clone(),
                id: ScriptId::new(),
                project,
                name: spec.name.clone(),
                active: None,
                next_version: 1,
                cron_slots: Vec::new(),
                delivery: None,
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
        };

        let version = if let Some(mut version) =
            records::get::<Version>(&tx, VERSION_BY_ID, params![script.id, id])?
        {
            match version.state {
                // A failed load may have been the host's; try again.
                VersionState::Failed => {
                    version.state = VersionState::Validating;
                    version.error = None;
                    update_version(&tx, &script, &version, now)?;
                }
                VersionState::Ready if script.active.as_ref() != Some(&version.id) => {
                    activate(&mut script, &version, now);
                    update_script(&tx, &script)?;
                }
                VersionState::Ready | VersionState::Validating => {}
            }
            version
        } else {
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
            insert_version(&tx, &script, &version, &modules, now)?;
            script.next_version += 1;
            update_script(&tx, &script)?;
            prune(&tx, &script)?;
            version
        };
        let receipt = Receipt::Deploy {
            script: script.id,
            version: version.id.clone(),
            input,
        };
        receipts::insert(&tx, self.scope, RequestKind::Script, request, &receipt, now)?;
        tx.commit()?;
        Ok(version)
    }

    // Makes an earlier ready version the one requests reach: the numbered one,
    // or else the latest ready version before the active one.
    pub fn rollback_script(
        &mut self,
        request: RequestId,
        target: impl Into<Target<ScriptId>>,
        version: Option<u64>,
        now: UnixMillis,
    ) -> Result<Script> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Script,
            request,
            |old: Receipt| match old {
                Receipt::Rollback {
                    target: original,
                    script,
                    version: chosen,
                } if chosen == version && target.matches(&script, &original) => Some(script),
                _ => None,
            },
        )?;
        if let Some(script) = replayed {
            return named::find_named(&tx, self.scope, script);
        }

        let mut script: Script = named::find_named(&tx, self.scope, &target)?;
        let all = list_versions(&tx, script.id)?;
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
            update_script(&tx, &script)?;
        }

        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Script,
            request,
            &Receipt::Rollback {
                target: target.to_string(),
                script: script.id,
                version,
            },
            now,
        )?;
        tx.commit()?;
        Ok(script)
    }

    pub fn remove_script(&mut self, target: impl Into<Target<ScriptId>>) -> Result<Script> {
        let tx = self.connection.write()?;
        let mut script: Script = named::find_named(&tx, self.scope, target)?;
        if let Some(class) = durables::backed_by(&tx, script.project, &script.name)? {
            return Err(StoreError::conflict(format!(
                "durable class {class} is backed by script {}; remove the class first",
                script.name
            )));
        }

        let mut reconciled = kinds::kinds_of_script(&tx, script.project, script.name.as_str())?;
        if let Some(kind) = reconciled.pop_first() {
            return Err(StoreError::conflict(format!(
                "kind {kind} is reconciled by script {}; remove the kind first",
                script.name
            )));
        }

        if script.state != ScriptState::Removed {
            script.state = ScriptState::Removed;
            script.active = None;
            update_script(&tx, &script)?;
            records::execute(&tx, DELETE_VERSIONS, [script.id])?;
            access::remove_subject(&tx, &Subject::Script { id: script.id })?;
        }

        tx.commit()?;
        Ok(script)
    }

    // A script that its project's script host acts for, with the spec of the
    // version its requests run.
    pub fn acting_script(&self, target: impl Into<Target<ScriptId>>) -> Result<(Script, Spec)> {
        let target = target.into();
        let tx = self.connection.snapshot()?;
        let script: Script = named::find_named(&tx, self.scope, &target)?;
        if script.state == ScriptState::Removed {
            return Err(StoreError::missing(Resource::Script, target.to_string()));
        }

        let active = script.active.clone().ok_or_else(|| {
            StoreError::conflict(format!("script {} has no active version", script.name))
        })?;
        let version = find_version(&tx, script.id, &active)?;
        Ok((script, version.spec))
    }

    // What a script host of the project runs, with the shards of
    // durable classes that its `attempt` owns, and why it refuses invocations
    // while a budget on a script meter is used up.
    pub fn script_host_view(&self, attempt: AttemptId) -> Result<HostView> {
        let project = self.project();
        let tx = self.connection.snapshot()?;
        let terms = projects::terms(&tx, project)?;
        let mut view = Vec::new();
        for script in records::list::<Script>(&tx, LIST_SCRIPTS, [self.scope.glob()])? {
            let all = list_versions(&tx, script.id)?;
            let active = all
                .iter()
                .find(|version| script.active.as_ref() == Some(&version.id));
            view.push(HostScript {
                name: script.name.clone(),
                active: script.active.clone(),
                build: active
                    .map(|version| build(&tx, project, version))
                    .transpose()?,
                crons: active.map_or_default(|version| version.spec.crons.clone()),
                cron_slots: script.cron_slots.clone(),
                events: active.map_or_default(|version| version.spec.events.clone()),
                kinds: kinds::kinds_of_script(&tx, project, script.name.as_str())?,
                validating: all
                    .iter()
                    .filter(|version| version.state == VersionState::Validating)
                    .map(|version| version.id.clone())
                    .collect(),
                limits: active.map(|version| version.limits.within(&terms)),
            });
        }

        let spent = quota::spent(&tx, &terms, Overrun::Refuse, |_, measure| {
            measure.drawn_by_scripts()
        })?;
        let durables_spent = quota::spent(&tx, &terms, Overrun::Refuse, |_, measure| {
            measure.drawn_by_durables(true)
        })?;
        Ok(HostView {
            scripts: view,
            durables: durables::host_classes(&tx, project, attempt)?,
            refused: spent.map(|spent| spent.reason),
            refused_durables: durables_spent.map(|spent| spent.reason),
        })
    }

    // Adds what a script host's invocations and objects used to the usage
    // buckets of the hour it reported in. A report whose sequence number the
    // attempt already sent was counted then.
    pub fn report_script_meters(
        &mut self,
        attempt: AttemptId,
        report: &MeterReport,
        now: UnixMillis,
    ) -> Result<()> {
        let project = self.project();
        let tx = self.connection.write()?;
        if !metering::first(&tx, &attempt.to_string(), report.sequence, now)? {
            return Ok(());
        }

        let mut ledger = Ledger::open(&tx)?;
        for meter in &report.scripts {
            // A script removed since its invocations ran is not billed.
            let Some(script) = named::get_in::<Script>(&tx, project, &meter.script)? else {
                continue;
            };
            let owner = Owner::new(
                project,
                "script",
                script.id,
                &script.name,
                &Labels::default(),
            );
            for (kind, amount) in [
                (Meter::ScriptInvocations, meter.invocations),
                (Meter::ScriptCpuMs, meter.cpu_ms),
            ] {
                ledger.add(&owner, kind.into(), now, amount.saturating_mul(MILLI))?;
            }
        }

        durables::report_objects(&tx, &mut ledger, project, attempt, report, now)?;
        ledger.write(&tx)?;
        tx.commit()
    }

    // A version of a script in the project, with its vars and secrets.
    pub fn load_script_version(
        &self,
        keyring: &Keyring,
        id: ContentDigest,
    ) -> Result<LoadedVersion> {
        let tx = self.connection.snapshot()?;
        let project = self.project();
        let script = find_version_owner(&tx, project, &id)?;
        let version = find_version(&tx, script.id, &id)?;
        let modules = find_modules(&tx, script.id, &id)?;
        let mut env: BTreeMap<String, String> = self
            .secret_values(keyring, project, &version.spec.secrets, &version.spec.vars)?
            .expose()
            .clone();
        env.extend(version.spec.vars.clone());
        Ok(LoadedVersion {
            build: build(&tx, project, &version)?,
            id,
            script: script.name,
            durables: bound_classes(&tx, project, &version.spec)?,
            buckets: version.spec.buckets.clone(),
            kms: version
                .spec
                .kms
                .iter()
                .map(|(binding, key)| (binding.clone(), key.name.clone()))
                .collect(),
            ca: version
                .spec
                .ca
                .iter()
                .map(|(binding, authority)| (binding.clone(), authority.name.clone()))
                .collect(),
            functions: version.spec.functions.clone(),
            ledgers: version.spec.ledgers.clone(),
            sandboxes: version.spec.sandboxes.is_some(),
            events: version.spec.events.clone(),
            main: version.spec.main,
            modules,
            env,
            limits: version.limits.within(&projects::terms(&tx, project)?),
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
        let mut script = find_version_owner(&tx, project, &id)?;
        let mut version = find_version(&tx, script.id, &id)?;
        if version.state != VersionState::Validating {
            return Ok(());
        }

        if let Some(error) = error {
            version.state = VersionState::Failed;
            version.error = Some(error);
        } else {
            version.state = VersionState::Ready;
            let newer = match &script.active {
                None => true,
                Some(active) => find_version(&tx, script.id, active)?.number < version.number,
            };
            if newer {
                activate(&mut script, &version, now);
                update_script(&tx, &script)?;
            }
        }

        update_version(&tx, &script, &version, now)?;
        tx.commit()
    }

    // Claims one slot of a script's cron for the calling script host; a slot
    // runs once, on the host that claims it first.
    pub fn claim_script_cron(
        &mut self,
        target: impl Into<Target<ScriptId>>,
        claim: &CronClaim,
        now: UnixMillis,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut script: Script = named::find_named(&tx, self.scope, target)?;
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
        update_script(&tx, &script)?;
        tx.commit()?;
        Ok(true)
    }

    // Claims or renews the delivery of a script's events for a script host
    // attempt, first moving the cursor past what its last batch delivered.
    // The cursor starts at the newest event when the script first declares
    // events.
    pub fn claim_script_events(
        &mut self,
        target: impl Into<Target<ScriptId>>,
        attempt: AttemptId,
        claim: &EventClaim,
        now: UnixMillis,
    ) -> Result<EventLease> {
        let tx = self.connection.write()?;
        let mut script: Script = named::find_named(&tx, self.scope, target)?;
        let declares = match &script.active {
            Some(active) => !find_version(&tx, script.id, active)?.spec.events.is_empty(),
            None => false,
        };
        if !declares || script.state == ScriptState::Removed {
            if script.delivery.take().is_some() {
                update_script(&tx, &script)?;
                tx.commit()?;
            }
            return Ok(EventLease {
                held: false,
                after: 0,
            });
        }

        let delivery = match &mut script.delivery {
            Some(delivery) => delivery,
            None => script.delivery.insert(Delivery {
                after: events::last_sequence(&tx)?,
                holder: None,
                held_until: now,
            }),
        };
        let mine = delivery.holder == Some(attempt);
        if !mine && delivery.holder.is_some() && delivery.held_until > now {
            return Ok(EventLease {
                held: false,
                after: delivery.after,
            });
        }

        if mine && let Some(through) = claim.delivered {
            delivery.after = delivery.after.max(through);
        }

        delivery.holder = Some(attempt);
        delivery.held_until = now.after(EVENT_LEASE_MS);
        let lease = EventLease {
            held: true,
            after: delivery.after,
        };
        update_script(&tx, &script)?;
        tx.commit()?;
        Ok(lease)
    }
}

#[cfg(test)]
mod tests;
