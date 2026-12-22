use std::{collections::BTreeSet, fmt};

use capsid_core::{
    len_u64, range,
    units::{DAY_MS, KIB, MINUTE_MS, SECOND_MS},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    BucketId, CustomObjectId, KindId, NAME, ProjectId, RequestId, Validate, VolumeId, WorkloadId,
    access::ObjectKind,
    error::{Error, Result},
    script::Delivery,
    time::UnixMillis,
};

pub const MAX_KINDS: u64 = 64;

// Objects of one kind in one project.
pub const MAX_OBJECTS: u64 = 1_000;

pub const MAX_SCHEMA_BYTES: u64 = 64 * KIB;

pub const MAX_SPEC_BYTES: u64 = 64 * KIB;

pub const MAX_STATUS_BYTES: u64 = 64 * KIB;

pub const MAX_FINALIZERS: usize = 16;

pub const DEFAULT_RESYNC_EVERY_MS: u64 = 10 * MINUTE_MS;

const MIN_RESYNC_EVERY_MS: u64 = MINUTE_MS;

const MAX_RESYNC_EVERY_MS: u64 = DAY_MS;

// The most objects one answer to a reconciler carries.
pub const MAX_WORK_OBJECTS: usize = 100;

// How long a reconciler holds a kind after it last asked for work; another
// takes over once it lapses.
pub const RECONCILE_LEASE_MS: u64 = 30 * SECOND_MS;

// The longest one ask for work waits for a change.
pub const MAX_WORK_WAIT_MS: u64 = 10 * SECOND_MS;

// Names the object that owns what a request of the kind's script creates.
pub const OWNER_HEADER: &str = "x-capsid-owner";

// A kind's name: a name in lowercase that no built-in kind of record has, since
// grants and actions name both the same way.
pub fn validate_kind_name(name: &str) -> Result<()> {
    NAME.validate(name)?;
    if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(Error::invalid(format!(
            "a kind's name is in lowercase: {name}"
        )));
    }

    if ObjectKind::from_name(name).is_some() || name == "object" {
        return Err(Error::invalid(format!(
            "{name} is the name of one of Capsid's own kinds"
        )));
    }
    Ok(())
}

pub fn validate_finalizer(name: &str) -> Result<()> {
    Ok(NAME.validate(name)?)
}

// Who reconciles a kind's objects: a script of the kind's project, or the
// sandboxes of one of its workloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconciler<'a> {
    Script(&'a str),

    Workload(&'a str),
}

impl fmt::Display for Reconciler<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Script(name) => write!(formatter, "script {name}"),
            Self::Workload(name) => write!(formatter, "workload {name}"),
        }
    }
}

// What a project declares about a kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KindSpec {
    // The script or the workload of the kind's project that reconciles its
    // objects; a kind names one of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resync_every_ms: Option<u64>,

    // JSON Schema, draft 2020-12, that each object's spec must match.
    pub schema: Value,
}

impl KindSpec {
    pub fn resync_every_ms(&self) -> u64 {
        self.resync_every_ms.unwrap_or(DEFAULT_RESYNC_EVERY_MS)
    }

    pub fn reconciler(&self) -> Result<Reconciler<'_>> {
        match (&self.script, &self.workload) {
            (Some(script), None) => Ok(Reconciler::Script(script)),
            (None, Some(workload)) => Ok(Reconciler::Workload(workload)),
            _ => Err(Error::invalid(
                "a kind names the script or the workload that reconciles it",
            )),
        }
    }
}

impl Validate for KindSpec {
    fn validate(&self) -> Result<()> {
        match self.reconciler()? {
            Reconciler::Script(name) | Reconciler::Workload(name) => NAME.validate(name)?,
        }

        if let Some(every) = self.resync_every_ms {
            range::check(
                "resync_every_ms",
                every,
                MIN_RESYNC_EVERY_MS..=MAX_RESYNC_EVERY_MS,
            )?;
        }

        if !self.schema.is_object() {
            return Err(Error::invalid("a kind's schema is a JSON object"));
        }

        if len_u64(serde_json::to_vec(&self.schema)?.len()) > MAX_SCHEMA_BYTES {
            return Err(Error::invalid(format!(
                "a kind's schema is at most {MAX_SCHEMA_BYTES} bytes"
            )));
        }
        Ok(())
    }
}

// A kind as `capsid kind deploy` reads it from a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KindFile {
    pub name: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resync_every_ms: Option<u64>,

    pub schema: Value,
}

impl KindFile {
    pub fn into_parts(self) -> (String, KindSpec) {
        (
            self.name,
            KindSpec {
                script: self.script,
                workload: self.workload,
                resync_every_ms: self.resync_every_ms,
                schema: self.schema,
            },
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Kind {
    pub id: KindId,

    pub project: ProjectId,

    pub name: String,

    pub spec: KindSpec,

    // How far the reconciler has come through the events of the kind's
    // objects, and which attempt holds the kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<Delivery>,

    pub created_at: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutKind {
    pub spec: KindSpec,
}

// A record of a kind that a project declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CustomObject {
    pub id: CustomObjectId,

    pub kind: KindId,

    pub kind_name: String,

    pub project: ProjectId,

    pub name: String,

    pub spec: Value,

    // What the kind's reconciler last wrote about the object.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub status: Value,

    // Grows each time the spec changes.
    pub generation: u64,

    // Grows on every write, so that a writer can find out that another wrote
    // first.
    pub revision: u64,

    // Names that the reconciler holds the object's removal with.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub finalizers: BTreeSet<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removing_since: Option<UnixMillis>,

    pub created_at: UnixMillis,

    pub updated_at: UnixMillis,
}

impl CustomObject {
    // How grants and events name it: by its kind, so that a grant on the kind
    // reaches it.
    pub fn access_id(&self) -> String {
        object_access_id(self.kind, self.id)
    }

    pub fn state(&self) -> &'static str {
        if self.removing_since.is_some() {
            "removing"
        } else {
            "active"
        }
    }
}

pub fn object_access_id(kind: KindId, object: CustomObjectId) -> String {
    format!("{kind}/{object}")
}

// The kind of an object's access ID.
pub fn kind_of_access_id(id: &str) -> Option<&str> {
    id.split_once('/').map(|(kind, _)| kind)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ApplyObject {
    pub request_id: RequestId,

    pub spec: Value,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_revision: Option<u64>,
}

impl Validate for ApplyObject {
    fn validate(&self) -> Result<()> {
        bounded("spec", &self.spec, MAX_SPEC_BYTES)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RemoveObject {
    // Drops the finalizers of an object whose reconciler is gone.
    #[serde(default)]
    pub force: bool,
}

// An object as `capsid object apply` reads it from a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectFile {
    pub kind: String,

    pub name: String,

    pub spec: Value,
}

// A record that an object owns, which goes once the object is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Owned {
    Workload(WorkloadId),

    Volume(VolumeId),

    Bucket(BucketId),
}

// A reconciler's ask for the objects to bring about.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkClaim {
    // The sequence through which the reconciler took the last answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<u64>,

    // Every object of the kind, for a reconciler that starts or resyncs.
    #[serde(default)]
    pub all: bool,

    #[serde(default)]
    pub wait_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Work {
    // Whether the asker reconciles the kind; another one does if not.
    pub held: bool,

    pub objects: Vec<CustomObject>,

    // The sequence to ask after next time.
    pub next: u64,

    // Whether more objects wait than one answer carries.
    #[serde(default)]
    pub more: bool,

    pub resync_every_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutStatus {
    pub status: Value,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_revision: Option<u64>,
}

impl Validate for PutStatus {
    fn validate(&self) -> Result<()> {
        bounded("status", &self.status, MAX_STATUS_BYTES)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutFinalizer {
    pub name: String,

    // Holds the removal if true, and lets it go if false.
    pub held: bool,
}

impl Validate for PutFinalizer {
    fn validate(&self) -> Result<()> {
        validate_finalizer(&self.name)
    }
}

fn bounded(what: &str, value: &Value, limit: u64) -> Result<()> {
    if len_u64(serde_json::to_vec(value)?.len()) > limit {
        return Err(Error::invalid(format!(
            "an object's {what} is at most {limit} bytes"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_kind_is_named_in_lowercase_and_not_after_a_built_in_kind() -> Result {
        validate_kind_name("postgres")?;
        assert!(validate_kind_name("Postgres").is_err());
        assert!(validate_kind_name("instance").is_err());
        assert!(validate_kind_name("object").is_err());
        Ok(())
    }

    #[test]
    fn test_a_kind_spec_takes_an_object_schema_and_a_bounded_resync() -> Result {
        let spec = |schema: Value, resync_every_ms| KindSpec {
            script: Some("operator".to_owned()),
            workload: None,
            resync_every_ms,
            schema,
        };
        spec(serde_json::json!({"type": "object"}), None).validate()?;
        assert!(spec(serde_json::json!(true), None).validate().is_err());
        assert!(spec(serde_json::json!({}), Some(1_000)).validate().is_err());
        Ok(())
    }

    #[test]
    fn test_a_kind_names_one_reconciler() -> Result {
        let spec = |script: Option<&str>, workload: Option<&str>| KindSpec {
            script: script.map(str::to_owned),
            workload: workload.map(str::to_owned),
            resync_every_ms: None,
            schema: serde_json::json!({}),
        };
        assert_eq!(
            spec(None, Some("operator")).reconciler()?,
            Reconciler::Workload("operator")
        );
        assert!(spec(Some("operator"), Some("operator")).validate().is_err());
        assert!(spec(None, None).validate().is_err());
        Ok(())
    }

    #[test]
    fn test_an_access_id_names_the_kind() {
        let kind = KindId::new();
        let object = CustomObjectId::new();
        let id = object_access_id(kind, object);
        assert_eq!(kind_of_access_id(&id), Some(kind.to_string().as_str()));
    }
}
