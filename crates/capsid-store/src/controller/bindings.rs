use std::collections::{BTreeMap, BTreeSet};

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    BucketId, DatasetId, EgressId, IssuerId, LedgerId, ProjectId, SecretId, WorkloadId,
    api::Dependents,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params, types::FromSql};

use crate::scope::{Scope, in_scope};

// Whether the record of `r` names what ?2 names or ?3 identifies at one of the
// places in ?4, which are patterns over the path and the key of a value. A
// binding to a secret is its name, alone or followed by `@` or `:`. ?5 is the
// number of a dataset's version, or NULL.
macro_rules! binds {
    () => {
        "(instr(r.record, ?2) > 0 OR instr(r.record, ?3) > 0) AND EXISTS (
            SELECT 1 FROM json_tree(r.record) b, json_each(?4) place
            WHERE b.type = 'text' AND b.path || '#' || b.key GLOB place.value
                AND (b.atom IN (?2, ?3)
                    OR substr(b.atom, 1, length(?2) + 1) IN (?2 || '@', ?2 || ':'))
                AND (?5 IS NULL OR json_extract(r.record, b.path || '.content.number') = ?5))"
    };
}

// The records of the projects that ?1 matches that bind it.
macro_rules! binding {
    ($label:literal, $project:literal, $from:literal, $live:literal) => {
        concat!(
            "SELECT DISTINCT ",
            $label,
            " FROM ",
            $from,
            " WHERE (",
            in_scope!($project, "?1"),
            ") AND ",
            $live,
            " AND ",
            binds!(),
            " ORDER BY 1"
        )
    };
}

macro_rules! users {
    ($label:literal, $project:literal, $from:literal, $live:literal) => {
        concat!(binding!($label, $project, $from, $live), " LIMIT 10")
    };
}

macro_rules! mounted_bundles {
    ($label:literal, $project:literal, $from:literal, $live:literal) => {
        concat!(
            "SELECT DISTINCT b.atom FROM ",
            $from,
            ", json_tree(r.record) b WHERE ",
            $live,
            " AND b.key = 'bundle' AND b.path GLOB '*.bundles[[]*'"
        )
    };
}

// The images named at the places in ?1. A definition may name one by its
// digest too, and otherwise has a name there.
macro_rules! named_images {
    ($label:literal, $project:literal, $from:literal, $live:literal) => {
        concat!(
            "SELECT DISTINCT b.atom FROM ",
            $from,
            ", json_tree(r.record) b, json_each(?1) place WHERE ",
            $live,
            " AND b.path || '#' || b.key = place.value AND b.atom GLOB 'sha256:*'"
        )
    };
}

// Every record that holds a launch, and so may bind something, by kind. Each
// revision or version of a live record counts, since a rollback can return to
// it.
macro_rules! launches {
    ($select:ident) => {
        &[
            (
                "instances",
                $select!(
                    "COALESCE(r.name, r.id)",
                    "r.project",
                    "instances r",
                    "r.state <> 'removed'"
                ),
            ),
            (
                "pending runs",
                $select!(
                    "COALESCE(r.name, r.request)",
                    "r.project",
                    "run_intents r",
                    "json_extract(r.record, '$.state.kind') = 'pending'"
                ),
            ),
            (
                "image builds",
                $select!(
                    "json_extract(r.record, '$.request.name')",
                    "r.project",
                    "image_builds r",
                    "r.state IN ('waiting', 'running')"
                ),
            ),
            (
                "workloads",
                $select!(
                    "COALESCE(o.name, o.id)",
                    "o.project",
                    "workload_revisions r JOIN workloads o ON o.id = r.workload",
                    "o.state <> 'removed'"
                ),
            ),
            (
                "pools",
                $select!(
                    "r.name",
                    "r.project",
                    "sandbox_pools r",
                    "r.name IS NOT NULL"
                ),
            ),
            (
                "functions",
                $select!(
                    "o.name",
                    "o.project",
                    "function_revisions r JOIN functions o ON o.id = r.function",
                    "o.name IS NOT NULL"
                ),
            ),
            (
                "durable classes",
                $select!(
                    "COALESCE(r.name, r.id)",
                    "r.project",
                    "durable_classes r",
                    "r.state <> 'removed'"
                ),
            ),
            (
                "scripts",
                $select!(
                    "COALESCE(o.name, o.id)",
                    "o.project",
                    "script_versions r JOIN scripts o ON o.id = r.script",
                    "o.state <> 'removed'"
                ),
            ),
        ]
    };
}

// How many names of one kind an answer has; the statements have it as well.
const MAX_NAMES: usize = 10;

const SECRET_NAME: &str = "SELECT name FROM managed_secrets WHERE id = ?1";

const EGRESS_NAME: &str = "SELECT name FROM egress_catalog WHERE id = ?1";

const BUCKET_NAME: &str = "SELECT name FROM buckets WHERE id = ?1";

const LEDGER_NAME: &str = "SELECT name FROM ledgers WHERE id = ?1";

const ISSUER_NAME: &str = "SELECT name FROM issuers WHERE id = ?1";

const DATASET_NAME: &str = "SELECT name FROM datasets WHERE id = ?1";

const LAUNCH_USERS: &[(&str, &str)] = launches!(users);

const LAUNCH_BUNDLES: &[(&str, &str)] = launches!(mounted_bundles);

const LAUNCH_IMAGES: &[(&str, &str)] = launches!(named_images);

// What keeps an image besides a launch.
macro_rules! image_records {
    ($select:ident) => {
        &[
            (
                "workloads",
                $select!(
                    "COALESCE(o.name, o.id)",
                    "o.project",
                    "workload_sources r JOIN workload_revisions v ON v.id = r.revision
                        JOIN workloads o ON o.id = v.workload",
                    "o.state <> 'removed'"
                ),
            ),
            (
                "checkpoints",
                $select!(
                    "COALESCE(r.name, r.id)",
                    "r.project",
                    "checkpoints r",
                    "r.state <> 'deleted'"
                ),
            ),
        ]
    };
}

const IMAGE_USERS: &[(&str, &str)] = image_records!(users);

const KEPT_IMAGES: &[(&str, &str)] = image_records!(named_images);

// Where a record names the image that it runs, as the path and the key of the
// value.
const IMAGE_PLACES: &[&str] = &[
    "$.spec#image",
    "$.sandbox#image",
    "$.source.spec#image",
    "$.state.resolved#image",
    "$.manifest.spec#image",
];

// What takes a secret besides a launch.
const SECRET_USERS: &[(&str, &str)] = &[
    (
        "log sinks",
        users!(
            "json_extract(r.record, '$.url')",
            "r.project",
            "log_sinks r",
            "TRUE"
        ),
    ),
    (
        "issuers",
        users!("r.name", "r.project", "issuers r", "TRUE"),
    ),
    (
        "registry logins",
        users!(
            "r.registry",
            "r.project",
            "(SELECT project, registry, json_object('login_secret', secret) AS record
                FROM registry_logins) r",
            "TRUE"
        ),
    ),
    (
        "egress policies",
        users!(
            "o.name",
            "o.project",
            "egress_revisions r JOIN egress_catalog o ON o.id = r.id AND o.revision = r.revision",
            "o.name IS NOT NULL"
        ),
    ),
];

// Policies name broker routes.
const EGRESS_USERS: &[(&str, &str)] = &[(
    "egress policies",
    users!(
        "o.name",
        "o.project",
        "egress_revisions r JOIN egress_catalog o ON o.id = r.id",
        "o.name IS NOT NULL"
    ),
)];

// Policies and broker routes that were removed, or that the leader made for a
// launch. They count only through what still uses them.
const LIST_UNNAMED_EGRESS: &str = binding!(
    "o.id",
    "o.project",
    "egress_revisions r JOIN egress_catalog o ON o.id = r.id",
    "o.name IS NULL"
);

// The live services whose current revision binds something.
const LIST_BINDING_SERVICES: &str = binding!(
    "o.id",
    "o.project",
    "workload_revisions r JOIN workloads o ON o.revision = r.id",
    "o.state <> 'removed' AND o.job IS NULL"
);

// Something that other records bind, by its ID.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Bound<'a> {
    Secret(SecretId),

    // A network policy or a broker route.
    Egress(EgressId),

    Bucket(BucketId),

    Ledger(LedgerId),

    Issuer(IssuerId),

    // A dataset, or one version of it.
    Dataset(DatasetId, Option<u32>),

    Image(&'a ContentDigest),
}

impl Bound<'_> {
    fn resource(self) -> Resource {
        match self {
            Self::Secret(_) => Resource::Secret,
            Self::Egress(_) => Resource::EgressRevision,
            Self::Bucket(_) => Resource::Bucket,
            Self::Ledger(_) => Resource::Ledger,
            Self::Issuer(_) => Resource::Issuer,
            Self::Dataset(..) => Resource::Dataset,
            Self::Image(_) => Resource::Image,
        }
    }

    fn id(self) -> String {
        match self {
            Self::Secret(id) => id.to_string(),
            Self::Egress(id) => id.to_string(),
            Self::Bucket(id) => id.to_string(),
            Self::Ledger(id) => id.to_string(),
            Self::Issuer(id) => id.to_string(),
            Self::Dataset(id, _) => id.to_string(),
            Self::Image(id) => id.to_string(),
        }
    }

    // An image has no name of its own; the names of a project lead to it.
    fn name_by_id(self) -> Option<&'static str> {
        match self {
            Self::Secret(_) => Some(SECRET_NAME),
            Self::Egress(_) => Some(EGRESS_NAME),
            Self::Bucket(_) => Some(BUCKET_NAME),
            Self::Ledger(_) => Some(LEDGER_NAME),
            Self::Issuer(_) => Some(ISSUER_NAME),
            Self::Dataset(..) => Some(DATASET_NAME),
            Self::Image(_) => None,
        }
    }

    // Where a binding to it stands in a record, as patterns over the path and
    // the key of a JSON value.
    fn places(self) -> &'static [&'static str] {
        match self {
            Self::Secret(_) => &[
                "*.secrets#*",
                "*.secrets.environment#*",
                "*.secrets.files#*",
                "$.headers#*",
                "$.spec#admin_secret",
                "$#login_secret",
                "$.definition.spec.secret#id",
            ],
            Self::Egress(_) => &["*.egress.*#id", "$.definition.spec.brokers.*#id"],
            // A script binds a bucket by name alone.
            Self::Bucket(_) => &["*.buckets#*", "*.buckets[[]*#name"],
            Self::Ledger(_) => &["*.ledgers[[.]*#name"],
            Self::Issuer(_) => &["*.secrets.credentials.*#issuer"],
            Self::Dataset(..) => &["*.datasets[[]*.pinned#dataset"],
            Self::Image(_) => IMAGE_PLACES,
        }
    }

    fn sources(self) -> impl Iterator<Item = (&'static str, &'static str)> {
        let others: &'static [(&str, &str)] = match self {
            Self::Secret(_) => SECRET_USERS,
            Self::Egress(_) => EGRESS_USERS,
            Self::Image(_) => IMAGE_USERS,
            _ => &[],
        };
        LAUNCH_USERS.iter().chain(others).copied()
    }

    // The projects below use a dataset or an image that is shared with them;
    // everything else belongs to one project.
    fn within(self, project: ProjectId) -> Scope {
        match self {
            Self::Dataset(..) | Self::Image(_) => Scope::Subtree(project),
            _ => Scope::Project(project),
        }
    }

    fn version(self) -> Option<u32> {
        match self {
            Self::Dataset(_, version) => version,
            _ => None,
        }
    }

    // A removed record no longer has a name, but may still be bound by its ID.
    fn name(self, connection: &Connection) -> Result<Option<String>> {
        let Some(sql) = self.name_by_id() else {
            return Ok(None);
        };
        let name: Option<Option<String>> = records::value(connection, sql, [self.id()])?;
        Ok(name.flatten())
    }

    fn query<T: FromSql>(
        self,
        connection: &Connection,
        project: ProjectId,
        sql: &str,
        name: Option<&str>,
    ) -> Result<Vec<T>> {
        records::values(
            connection,
            sql,
            params![
                self.within(project).glob(),
                name,
                self.id(),
                records::encode(self.places())?,
                self.version()
            ],
        )
    }
}

// What binds it in `project`, by kind, with up to ten names for each.
pub(crate) fn dependents(
    connection: &Connection,
    project: ProjectId,
    bound: Bound<'_>,
) -> Result<Vec<Dependents>> {
    let mut users = BTreeMap::new();
    collect(connection, project, bound, &mut users)?;
    Ok(users
        .into_iter()
        .map(|(kind, names)| Dependents {
            kind: kind.to_owned(),
            names: names.into_iter().take(MAX_NAMES).collect(),
        })
        .collect())
}

fn collect(
    connection: &Connection,
    project: ProjectId,
    bound: Bound<'_>,
    users: &mut BTreeMap<&'static str, BTreeSet<String>>,
) -> Result<()> {
    let name = bound.name(connection)?;
    for (kind, sql) in bound.sources() {
        let names: Vec<String> = bound.query(connection, project, sql, name.as_deref())?;
        if !names.is_empty() {
            users.entry(kind).or_default().extend(names);
        }
    }

    if let Bound::Secret(_) | Bound::Egress(_) = bound {
        let unnamed: Vec<EgressId> =
            bound.query(connection, project, LIST_UNNAMED_EGRESS, name.as_deref())?;
        for id in unnamed {
            collect(connection, project, Bound::Egress(id), users)?;
        }
    }
    Ok(())
}

fn described_each(dependents: &[Dependents]) -> Vec<String> {
    dependents
        .iter()
        .map(|used| format!("{} {}", used.kind, used.names.join(", ")))
        .collect()
}

// Dependents as text for a person, such as "instances web, db; pools warm".
pub(crate) fn described(dependents: &[Dependents]) -> String {
    described_each(dependents).join("; ")
}

pub(crate) fn users(
    connection: &Connection,
    project: ProjectId,
    bound: Bound<'_>,
) -> Result<Vec<String>> {
    Ok(described_each(&dependents(connection, project, bound)?))
}

pub(crate) fn ensure_unused(
    connection: &Connection,
    project: ProjectId,
    bound: Bound<'_>,
) -> Result<()> {
    let users = users(connection, project, bound)?;
    if users.is_empty() {
        return Ok(());
    }

    let resource = bound.resource();
    let name = bound.name(connection)?.unwrap_or_else(|| bound.id());
    Err(StoreError::conflict(format!(
        "{resource} {name} is still used by {}; remove them or bind another {resource} first",
        users.join("; ")
    )))
}

// The live services of `project` whose current revision binds it.
pub(crate) fn services(
    connection: &Connection,
    project: ProjectId,
    bound: Bound<'_>,
) -> Result<Vec<WorkloadId>> {
    let name = bound.name(connection)?;
    bound.query(connection, project, LIST_BINDING_SERVICES, name.as_deref())
}

// The images that something in any project runs, or may run again.
pub(crate) fn images(connection: &Connection) -> Result<BTreeSet<ContentDigest>> {
    let places = records::encode(IMAGE_PLACES)?;
    let mut named = BTreeSet::new();
    for (_, sql) in LAUNCH_IMAGES.iter().chain(KEPT_IMAGES) {
        named.extend(records::values::<ContentDigest>(
            connection,
            sql,
            [&places],
        )?);
    }
    Ok(named)
}

// The bundles that every live launch mounts.
pub(crate) fn bundles(connection: &Connection) -> Result<BTreeSet<ContentDigest>> {
    let mut mounted = BTreeSet::new();
    for (_, sql) in LAUNCH_BUNDLES {
        mounted.extend(records::values::<ContentDigest>(connection, sql, [])?);
    }
    Ok(mounted)
}
