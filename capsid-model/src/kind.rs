use std::{collections::BTreeSet, fmt};

use capsid_core::{
    len_u64, range, sql_text, string_newtype,
    units::{DAY_MS, KIB, MINUTE_MS, SECOND_MS},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    BucketId, CustomObjectId, KindId, NAME, Name, ProjectId, RequestId, Validate, VolumeId,
    WorkloadId,
    access::ObjectKind,
    error::{Error, Result},
    script::Delivery,
    time::UnixMillis,
};

pub const MAX_KINDS: u64 = 64;

// Objects of one kind in one project.
pub const MAX_OBJECTS: u64 = 1_000;

const MAX_SCHEMA_BYTES: u64 = 64 * KIB;

const MAX_SPEC_BYTES: u64 = 64 * KIB;

const MAX_STATUS_BYTES: u64 = 64 * KIB;

pub const MAX_FINALIZERS: usize = 16;

const DEFAULT_RESYNC_EVERY_MS: u64 = 10 * MINUTE_MS;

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

string_newtype! {
    // A name in lowercase that no built-in kind of record has, since grants
    // and actions name both the same way.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct KindName(String);
    error = Error;
}

sql_text!(KindName);

impl KindName {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        NAME.validate(&value)?;
        if value.bytes().any(|byte| byte.is_ascii_uppercase()) {
            return Err(Error::invalid(format!(
                "a kind's name is in lowercase: {value}"
            )));
        }

        if ObjectKind::from_name(&value).is_some() || value == "object" {
            return Err(Error::invalid(format!(
                "{value} is the name of one of Capsid's own kinds"
            )));
        }
        Ok(Self(value))
    }
}

// Who reconciles a kind's objects: a script of the kind's project, or the
// sandboxes of one of its workloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconciler<'a> {
    Script(&'a Name),

    Workload(&'a Name),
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
    pub script: Option<Name>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<Name>,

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
        self.reconciler()?;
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

// A kind as `capsid kind deploy` reads it from a file. The flattened spec takes
// its own fields; what is left over is unknown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KindFile {
    pub name: KindName,

    #[serde(flatten)]
    pub spec: KindSpec,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "ReconcilerKind"))]
#[serde(deny_unknown_fields)]
pub struct Kind {
    pub id: KindId,

    pub project: ProjectId,

    pub name: KindName,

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
pub struct PutKindRequest {
    pub spec: KindSpec,
}

// A record of a kind that a project declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CustomObject {
    pub id: CustomObjectId,

    pub kind: KindId,

    pub kind_name: KindName,

    pub project: ProjectId,

    pub name: Name,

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
    pub finalizers: BTreeSet<Name>,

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

fn object_access_id(kind: KindId, object: CustomObjectId) -> String {
    format!("{kind}/{object}")
}

// The kind of an object's access ID.
pub fn kind_of_access_id(id: &str) -> Option<&str> {
    id.split_once('/').map(|(kind, _)| kind)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ApplyObjectRequest {
    pub request_id: RequestId,

    pub spec: Value,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_revision: Option<u64>,
}

impl Validate for ApplyObjectRequest {
    fn validate(&self) -> Result<()> {
        bounded("spec", &self.spec, MAX_SPEC_BYTES)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RemoveObjectRequest {
    // Drops the finalizers of an object whose reconciler is gone.
    #[serde(default)]
    pub force: bool,
}

// An object as `capsid object put` reads it from a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ObjectFile {
    pub kind: KindName,

    pub name: Name,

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
pub struct PutStatusRequest {
    pub status: Value,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_revision: Option<u64>,
}

impl Validate for PutStatusRequest {
    fn validate(&self) -> Result<()> {
        bounded("status", &self.status, MAX_STATUS_BYTES)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutFinalizerRequest {
    pub name: Name,

    // Holds the removal if true, and lets it go if false.
    pub held: bool,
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
    use crate::testing::valid_name;

    #[test]
    fn test_a_kind_is_named_in_lowercase_and_not_after_a_built_in_kind() -> Result {
        KindName::create("postgres")?;
        for refused in ["Postgres", "instance", "object"] {
            assert!(KindName::create(refused).is_err(), "{refused}");
        }

        Ok(())
    }

    #[test]
    fn test_a_kind_spec_takes_an_object_schema_and_a_bounded_resync() -> Result {
        let spec = |schema: Value, resync_every_ms| KindSpec {
            script: Some(valid_name("operator")),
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
    fn test_a_kind_file_takes_the_fields_of_the_spec_and_no_others() -> Result {
        let mut file = serde_json::json!({
            "name": "postgres",
            "script": "operator",
            "schema": {"type": "object"},
        });
        let parsed: KindFile = serde_json::from_value(file.clone())?;
        assert_eq!(parsed.spec.script, Some(valid_name("operator")));
        file["scripts"] = "operator".into();
        assert!(serde_json::from_value::<KindFile>(file).is_err());
        Ok(())
    }

    #[test]
    fn test_a_kind_names_one_reconciler() -> Result {
        let spec = |script: Option<&str>, workload: Option<&str>| KindSpec {
            script: script.map(valid_name),
            workload: workload.map(valid_name),
            resync_every_ms: None,
            schema: serde_json::json!({}),
        };
        assert_eq!(
            spec(None, Some("operator")).reconciler()?,
            Reconciler::Workload(&valid_name("operator"))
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
