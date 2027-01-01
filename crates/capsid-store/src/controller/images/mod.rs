mod awaited;
mod removal;
mod steps;

use std::{collections::BTreeSet, num::NonZeroU32};

use capsid_core::units::{HOUR_MS, MIB};
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    ImageNameId, InstanceId, NodeId, ProjectId, RegistryReference, RequestId,
    access::Principal,
    image::{
        Image, Layer, ObjectSpec,
        request::Source,
        version::{
            ImageHistory, ImageInspection, ImageSelector, NamedImage, Origin, RollbackRequest,
            TagRequest, Tagged, Version, validate_name,
        },
    },
    project::{Limit, Share, Usage},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, Row, params, types::FromSql};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore,
        projects::{path_ids, quota},
    },
    receipts::{self, RequestKind},
    scope::{Scope, in_projects},
};

// How far apart the times are that a name's last use is recorded at.
const USE_INTERVAL_MS: u64 = HOUR_MS;

// The rows of a table that project ?1 sees: its own, those that a project above
// it in ?2, a JSON array from the nearest, shares, and those that any other
// shares with every project. The lowest rank comes first.
macro_rules! with_seen {
    ($table:literal, $query:literal) => {
        concat!(
            "
    WITH seen AS (
        SELECT s.*, CASE
            WHEN s.project = ?1 THEN 0
            WHEN a.key IS NOT NULL THEN a.key + 1
            ELSE 1000 END AS rank
        FROM ",
            $table,
            " s LEFT JOIN json_each(?2) a ON a.value = s.project
        WHERE s.project = ?1 OR (a.key IS NOT NULL AND s.share = 'subtree')
            OR s.share = 'cluster')",
            $query
        )
    };
}

use with_seen;

const LIST_NAMES: &str = "SELECT record, 0 FROM image_names ORDER BY name, project";

const LIST_SEEN: &str = with_seen!(
    "image_names",
    "
    SELECT record, rank FROM (
        SELECT name, record, rank,
            ROW_NUMBER() OVER (PARTITION BY name ORDER BY rank, id) AS place
        FROM seen)
    WHERE place = 1 ORDER BY name"
);

const SEEN_BY_NAME: &str = with_seen!(
    "image_names",
    "
    SELECT record, rank FROM seen WHERE name = ?3 ORDER BY rank, id LIMIT 1"
);

// A pull records what its reference led to, which is an index for an image of
// several platforms.
const SEEN_BY_DIGEST: &str = with_seen!(
    "image_names",
    "
    SELECT seen.record, seen.rank, v.record
    FROM seen JOIN image_versions v ON v.line = seen.id
    WHERE v.image = ?3 OR json_extract(v.record, '$.origin.digest') = ?3
    ORDER BY seen.rank, seen.id, v.number DESC LIMIT 1"
);

const SEEN_IMAGE: &str = with_seen!(
    "project_images",
    "
    SELECT EXISTS(SELECT 1 FROM seen WHERE image = ?3)"
);

const SEEN_WITH_BLOB: &str = with_seen!(
    "project_images",
    "
    SELECT i.record FROM seen JOIN image_blobs b ON b.image = seen.image
    JOIN images i ON i.id = b.image
    WHERE b.digest = ?3 LIMIT 1"
);

const LINE_BY_ID: &str = "SELECT record FROM image_names WHERE id = ?1";

const LINE_IN_PROJECT: &str = "SELECT record FROM image_names WHERE project = ?1 AND name = ?2";

const PUT_LINE: &str = "
    INSERT INTO image_names (id, project, name, share, record) VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(id) DO UPDATE SET share = excluded.share, record = excluded.record";

const VERSION_BY_NUMBER: &str = "SELECT record FROM image_versions WHERE line = ?1 AND number = ?2";

const LIST_VERSIONS: &str =
    "SELECT record FROM image_versions WHERE line = ?1 ORDER BY number DESC";

const INSERT_VERSION: &str = "
    INSERT INTO image_versions (line, number, image, record) VALUES (?1, ?2, ?3, ?4)";

const IMAGE_BY_ID: &str = "SELECT record FROM images WHERE id = ?1";

const LIST_IMAGES: &str = "SELECT record FROM images ORDER BY id";

const PUT_IMAGE: &str = "
    INSERT INTO images (id, added_at, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(id) DO UPDATE SET added_at = excluded.added_at";

const PUT_BLOB: &str = "
    INSERT INTO image_blobs (image, digest, bytes) VALUES (?1, ?2, ?3)
    ON CONFLICT(image, digest) DO NOTHING";

const PROJECT_HAS_BLOB: &str = "
    SELECT EXISTS(SELECT 1 FROM image_blobs b
        JOIN project_images p ON p.image = b.image
        WHERE b.digest = ?1 AND p.project = ?2)";

const WORKER_NEEDS: &str = "
    SELECT EXISTS(SELECT 1 FROM instances
        WHERE node = ?1 AND image = ?2 AND state <> 'removed')";

const HAS_BLOB: &str = "
    SELECT EXISTS(SELECT 1 FROM image_blobs WHERE image = ?1 AND digest = ?2)";

// A project's images share equal blobs, so each counts once for it.
const STORED_BYTES: &str = concat!(
    "SELECT COALESCE(SUM(bytes), 0) FROM (
        SELECT DISTINCT p.project, b.digest, b.bytes FROM project_images p
        JOIN image_blobs b ON b.image = p.image
        WHERE ",
    in_projects!("p.project", "?1"),
    ")"
);

const LIST_BLOBS: &str = "
    SELECT DISTINCT n.record, b.digest, b.bytes FROM image_names n
    JOIN image_versions v ON v.line = n.id
    JOIN image_blobs b ON b.image = v.image
    ORDER BY n.id, b.digest";

const LIST_STEP_BLOBS: &str = "
    SELECT DISTINCT s.project, b.digest, b.bytes FROM image_steps s
    JOIN image_blobs b ON b.image = s.image
    ORDER BY s.project";

// A name of a project, with the versions that it had.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Line {
    pub(crate) id: ImageNameId,

    pub(crate) project: ProjectId,

    pub(crate) name: String,

    share: Share,

    // The number of the version that the name alone means.
    current: u32,

    // The last number that it gave to a version.
    newest: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    used_at: Option<UnixMillis>,
}

impl Line {
    // A name that has no version until `insert_version` gives it the first.
    fn new(project: ProjectId, name: &str) -> Self {
        Self {
            id: ImageNameId::new(),
            project,
            name: name.to_owned(),
            share: Share::default(),
            current: 0,
            newest: 0,
            used_at: None,
        }
    }

    fn describe(self, foreign: bool, current: Version) -> NamedImage {
        NamedImage {
            id: self.id,
            project: self.project,
            name: self.name,
            share: self.share,
            foreign,
            current,
            used_at: self.used_at,
        }
    }

    fn tagged(&self, version: &Version) -> Tagged {
        Tagged {
            name: self.name.clone(),
            number: version.number,
            image: version.image.clone(),
        }
    }
}

// A name as a project sees it.
struct Seen {
    line: Line,

    foreign: bool,
}

// What a request asked to make a version of.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum VersionRequest {
    Fetch {
        source: Source,
    },

    Build,

    Commit {
        instance: InstanceId,

        base_process: bool,
    },

    Tag {
        image: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Add { asked: VersionRequest, made: Tagged },

    Rollback { asked: String, made: Tagged },
}

impl Receipt {
    fn made(self) -> Tagged {
        match self {
            Self::Add { made, .. } | Self::Rollback { made, .. } => made,
        }
    }
}

fn seen(row: &Row<'_>) -> rusqlite::Result<(String, bool)> {
    Ok((row.get(0)?, row.get::<_, u32>(1)? > 0))
}

fn decode_seen((record, foreign): (String, bool)) -> Result<Seen> {
    Ok(Seen {
        line: records::decode(&record)?,
        foreign,
    })
}

// The projects above, from the nearest, for `with_seen`.
fn ancestors(connection: &Connection, project: ProjectId) -> Result<String> {
    let mut path = path_ids(connection, project)?;
    path.pop();
    path.reverse();
    records::encode(&path)
}

fn seen_by_name(connection: &Connection, project: ProjectId, name: &str) -> Result<Option<Seen>> {
    let ancestors = ancestors(connection, project)?;
    let lookup = |name: &str| {
        records::row(
            connection,
            SEEN_BY_NAME,
            params![project, ancestors, name],
            seen,
        )?
        .map(decode_seen)
        .transpose()
    };
    if let Some(found) = lookup(name)? {
        return Ok(Some(found));
    }

    // A pulled image has its whole reference as its name.
    match name.parse::<RegistryReference>() {
        Ok(reference) => lookup(&reference.to_string()),
        Err(_) => Ok(None),
    }
}

fn seen_by_digest(
    connection: &Connection,
    project: ProjectId,
    digest: &str,
) -> Result<Option<(Seen, Version)>> {
    let ancestors = ancestors(connection, project)?;
    let found = records::row(
        connection,
        SEEN_BY_DIGEST,
        params![project, ancestors, digest],
        |row| Ok((seen(row)?, row.get::<_, String>(2)?)),
    )?;
    found
        .map(|(seen, version)| Ok((decode_seen(seen)?, records::decode(&version)?)))
        .transpose()
}

fn find_version(connection: &Connection, line: &Line, number: u32) -> Result<Version> {
    records::find(
        connection,
        VERSION_BY_NUMBER,
        params![line.id, number],
        Resource::Image,
        format!("{}@{number}", line.name),
    )
}

fn current_version(connection: &Connection, line: &Line) -> Result<Version> {
    records::get(
        connection,
        VERSION_BY_NUMBER,
        params![line.id, line.current],
    )?
    .ok_or_else(|| {
        StoreError::corrupt(format!(
            "image {} lacks its current version {}",
            line.name, line.current
        ))
    })
}

fn versions(connection: &Connection, line: ImageNameId) -> Result<Vec<Version>> {
    records::list(connection, LIST_VERSIONS, [line])
}

fn find_record(connection: &Connection, id: &ContentDigest) -> Result<Image> {
    records::find(connection, IMAGE_BY_ID, [id], Resource::Image, id)
}

fn select(
    connection: &Connection,
    project: ProjectId,
    selector: &ImageSelector,
) -> Result<Option<(Seen, Version)>> {
    let (name, number) = match selector {
        ImageSelector::Id(id) => return seen_by_digest(connection, project, &id.to_string()),
        ImageSelector::Name { name, version } => (name, version.map(NonZeroU32::get)),
    };
    let Some(seen) = seen_by_name(connection, project, name)? else {
        return match name.parse::<RegistryReference>() {
            Ok(reference) if number.is_none() => reference.digest().map_or(Ok(None), |digest| {
                seen_by_digest(connection, project, digest)
            }),
            _ => Ok(None),
        };
    };
    let version = match number {
        Some(number) => find_version(connection, &seen.line, number)?,
        None => current_version(connection, &seen.line)?,
    };
    Ok(Some((seen, version)))
}

// A name that the project may change, since it's its own.
fn own_line(connection: &Connection, project: ProjectId, name: &str) -> Result<Line> {
    let seen = seen_by_name(connection, project, name)?
        .ok_or_else(|| StoreError::missing(Resource::Image, name))?;
    if seen.foreign {
        return Err(StoreError::denied(format!(
            "image {} is shared by another project, which alone changes it",
            seen.line.name
        )));
    }
    Ok(seen.line)
}

fn put_line(connection: &Connection, line: &Line) -> Result<()> {
    records::execute(
        connection,
        PUT_LINE,
        params![
            line.id,
            line.project,
            line.name,
            line.share,
            records::encode(line)?
        ],
    )?;
    Ok(())
}

fn put_image(connection: &Connection, image: &Image, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        PUT_IMAGE,
        params![image.id(), now, records::encode(image)?],
    )?;
    for blob in image.blobs() {
        records::execute(
            connection,
            PUT_BLOB,
            params![image.id(), blob.digest, blob.bytes],
        )?;
    }
    Ok(())
}

// Makes the image the newest version of the name and the current one.
fn insert_version(
    connection: &Connection,
    line: &mut Line,
    image: &Image,
    origin: Origin,
    actor: Option<Principal>,
    now: UnixMillis,
) -> Result<Version> {
    line.newest = line
        .newest
        .checked_add(1)
        .ok_or_else(|| StoreError::conflict("the image name has too many versions"))?;
    line.current = line.newest;
    put_line(connection, line)?;
    let version = Version {
        number: line.current,
        image: image.id().clone(),
        bytes: image.stored_bytes(),
        origin,
        created_at: now,
        created_by: actor,
    };
    records::execute(
        connection,
        INSERT_VERSION,
        params![
            line.id,
            version.number,
            version.image,
            records::encode(&version)?
        ],
    )?;
    Ok(version)
}

// What the project and those below it keep in images.
pub(crate) fn stored_mib(connection: &Connection, scope: Scope) -> Result<u64> {
    quota::stored_mib(connection, STORED_BYTES, scope)
}

// What a project keeps under a name, or as steps for no name.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Stored {
    pub(crate) project: ProjectId,

    pub(crate) name: Option<(ImageNameId, String)>,

    pub(crate) bytes: u64,
}

fn stored_blob<T: FromSql>(row: &Row<'_>) -> rusqlite::Result<(T, String, u64)> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

// The sizes for the meter. A blob that several names of a project have counts
// for the first of them, and for its steps if no name has it.
pub(crate) fn sizes(connection: &Connection) -> Result<Vec<Stored>> {
    let mut owned = Vec::new();
    for (record, blob, bytes) in records::rows(connection, LIST_BLOBS, [], stored_blob::<String>)? {
        let line: Line = records::decode(&record)?;
        owned.push((line.project, Some((line.id, line.name)), blob, bytes));
    }

    for (project, blob, bytes) in records::rows(connection, LIST_STEP_BLOBS, [], stored_blob)? {
        owned.push((project, None, blob, bytes));
    }

    let mut counted = BTreeSet::new();
    let mut sizes: Vec<Stored> = Vec::new();
    for (project, name, blob, bytes) in owned {
        if sizes
            .last()
            .is_none_or(|last| last.project != project || last.name != name)
        {
            sizes.push(Stored {
                project,
                name,
                bytes: 0,
            });
        }

        if counted.insert((project, blob))
            && let Some(size) = sizes.last_mut()
        {
            size.bytes += bytes;
        }
    }
    Ok(sizes)
}

fn replay(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
    name: &str,
    asked: &VersionRequest,
) -> Result<Option<Tagged>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Image,
        request,
        |old: Receipt| match old {
            Receipt::Add { asked: old, made } if old == *asked && made.name == name => Some(made),
            _ => None,
        },
    )
}

fn admit(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    blobs: &[ObjectSpec],
) -> Result<()> {
    let mut new = 0;
    for blob in blobs {
        if !records::exists(connection, PROJECT_HAS_BLOB, params![blob.digest, project])? {
            new += blob.bytes;
        }
    }

    let needed = Usage::from([(Limit::ImageMib, new.div_ceil(MIB))]);
    quota::admit(connection, home, project, &needed)
}

impl ControllerStore {
    // The names that the project sees, or every project's for a caller that
    // selected none.
    pub fn list_images(&self) -> Result<Vec<NamedImage>> {
        let tx = self.connection.snapshot()?;
        let rows = match self.scope.project() {
            None => records::rows(&tx, LIST_NAMES, [], seen)?,
            Some(project) => records::rows(
                &tx,
                LIST_SEEN,
                params![project, ancestors(&tx, project)?],
                seen,
            )?,
        };
        rows.into_iter()
            .map(|row| {
                let Seen { line, foreign } = decode_seen(row)?;
                let current = current_version(&tx, &line)?;
                Ok(line.describe(foreign, current))
            })
            .collect()
    }

    // What `selector` means to the project: a name, `NAME@N`, a reference that
    // was pulled, or the digest of an image that it has.
    pub fn get_image(&self, selector: &str) -> Result<Option<ImageInspection>> {
        let selector: ImageSelector = selector.parse()?;
        let tx = self.connection.snapshot()?;
        let Some((seen, version)) = select(&tx, self.project(), &selector)? else {
            return steps::inspect(&tx, self.project(), &selector);
        };
        let current = current_version(&tx, &seen.line)?;
        Ok(Some(ImageInspection {
            image: find_record(&tx, &version.image)?,
            name: Some(seen.line.describe(seen.foreign, current)),
            version: Some(version),
        }))
    }

    pub fn find_image(&self, selector: &str) -> Result<ImageInspection> {
        self.get_image(selector)?
            .ok_or_else(|| StoreError::missing(Resource::Image, selector))
    }

    pub fn image_history(&self, name: &str) -> Result<ImageHistory> {
        let name = name.parse::<ImageSelector>()?.into_name()?;
        let tx = self.connection.snapshot()?;
        let seen = seen_by_name(&tx, self.project(), &name)?
            .ok_or_else(|| StoreError::missing(Resource::Image, &name))?;
        let current = current_version(&tx, &seen.line)?;
        Ok(ImageHistory {
            versions: versions(&tx, seen.line.id)?,
            name: seen.line.describe(seen.foreign, current),
        })
    }

    // An image that a record names, in any project.
    pub fn find_image_record(&self, id: &ContentDigest) -> Result<Image> {
        find_record(&self.connection, id)
    }

    // Every image, whose blobs each controller keeps.
    pub fn list_image_records(&self) -> Result<Vec<Image>> {
        records::list(&self.connection, LIST_IMAGES, [])
    }

    // Whether something on the worker starts from the image, which nobody else
    // may read.
    pub fn worker_needs_image(&self, worker: NodeId, image: &ContentDigest) -> Result<bool> {
        Ok(
            records::exists(&self.connection, WORKER_NEEDS, params![worker, image])?
                || self
                    .awaited_images(worker)?
                    .iter()
                    .any(|awaited| awaited.image == *image),
        )
    }

    pub fn image_has_blob(&self, image: &ContentDigest, blob: &ContentDigest) -> Result<bool> {
        records::exists(&self.connection, HAS_BLOB, [image, blob])
    }

    // Notes that something is launched from an image that the project sees.
    pub fn use_image(&mut self, image: &ImageInspection, now: UnixMillis) -> Result<()> {
        let Some(name) = &image.name else {
            return self.use_step_image(image.image.id(), now);
        };
        let tx = self.connection.write()?;
        let Some(mut line) = records::get::<Line>(&tx, LINE_BY_ID, [name.id])? else {
            return Ok(());
        };
        if line
            .used_at
            .is_some_and(|used| used > now.before(USE_INTERVAL_MS))
        {
            return Ok(());
        }

        line.used_at = Some(now);
        put_line(&tx, &line)?;
        tx.commit()
    }

    // The version that the request with this ID made.
    pub fn find_image_receipt(&self, request: RequestId) -> Result<Option<Tagged>> {
        let receipt: Option<Receipt> =
            receipts::get(&self.connection, self.scope, RequestKind::Image, request)?;
        Ok(receipt.map(Receipt::made))
    }

    // The version of `name` that the same request made before.
    pub fn replay_image_version(
        &self,
        request: RequestId,
        name: &str,
        asked: &VersionRequest,
    ) -> Result<Option<Tagged>> {
        replay(&self.connection, self.scope, request, name, asked)
    }

    // Whether the project may store these blobs, before they are fetched.
    pub fn check_image_blobs(&self, blobs: &[ObjectSpec]) -> Result<()> {
        admit(&self.connection, self.home, self.project(), blobs)
    }

    // Those of `blobs` that are layers of an image that the project sees. That
    // one is in the cluster is told to nobody else.
    pub fn seen_layers(&self, blobs: &[ObjectSpec]) -> Result<Vec<Layer>> {
        let tx = self.connection.snapshot()?;
        let project = self.project();
        let path = ancestors(&tx, project)?;
        let mut layers = Vec::new();
        for blob in blobs {
            let image: Option<Image> =
                records::get(&tx, SEEN_WITH_BLOB, params![project, path, blob.digest])?;
            let found = image.into_iter().flat_map(|image| image.layers);
            layers.extend(found.into_iter().find(|layer| layer.blob == *blob));
        }
        Ok(layers)
    }

    // Stores an image that Capsid itself needs, without a name.
    pub fn add_image(&mut self, image: &Image, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        put_image(&tx, image, now)?;
        tx.commit()
    }

    // Moves the name to a new version, unless its current one is the same image.
    // The leader has the image's blobs.
    pub fn add_image_version(
        &mut self,
        request: RequestId,
        name: &str,
        asked: VersionRequest,
        image: &Image,
        origin: Origin,
        now: UnixMillis,
    ) -> Result<Tagged> {
        let project = self.project();
        let scope = Scope::Project(project);
        let tx = self.connection.write()?;
        if let Some(made) = replay(&tx, scope, request, name, &asked)? {
            return Ok(made);
        }

        let known: Option<Line> = records::get(&tx, LINE_IN_PROJECT, params![project, name])?;
        let current = known
            .as_ref()
            .map(|line| current_version(&tx, line))
            .transpose()?;
        let mut line = known.unwrap_or_else(|| Line::new(project, name));
        let version = match current {
            Some(current) if current.image == *image.id() => current,
            _ => {
                put_image(&tx, image, now)?;
                removal::trim(&tx, &line, 1)?;
                admit(&tx, self.home, project, &image.blobs())?;
                insert_version(&tx, &mut line, image, origin, self.actor.clone(), now)?
            }
        };
        let made = line.tagged(&version);
        let receipt = Receipt::Add {
            asked,
            made: made.clone(),
        };
        receipts::insert(&tx, scope, RequestKind::Image, request, &receipt, now)?;
        tx.commit()?;
        Ok(made)
    }

    // Gives an image that the project sees a name of its own.
    pub fn tag_image(&mut self, request: &TagRequest, now: UnixMillis) -> Result<Tagged> {
        validate_name(&request.name)?;
        let asked = VersionRequest::Tag {
            image: request.image.clone(),
        };
        if let Some(made) = self.replay_image_version(request.request_id, &request.name, &asked)? {
            return Ok(made);
        }

        let found = self.find_image(&request.image)?;
        let origin = match found.name.as_ref().zip(found.version.as_ref()) {
            Some((name, version)) => Origin::Tag {
                image: format!("{}@{}", name.name, version.number),
                project: name.foreign.then_some(name.project),
            },
            None => Origin::Tag {
                image: found.image.id().to_string(),
                project: None,
            },
        };
        self.add_image_version(
            request.request_id,
            &request.name,
            asked,
            &found.image,
            origin,
            now,
        )
    }

    pub fn rollback_image(&mut self, request: &RollbackRequest, now: UnixMillis) -> Result<Tagged> {
        let (name, number) = request.image.parse::<ImageSelector>()?.into_version()?;
        let project = self.project();
        let scope = Scope::Project(project);
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            scope,
            RequestKind::Image,
            request.request_id,
            |old: Receipt| match old {
                Receipt::Rollback { asked, made } if asked == request.image => Some(made),
                _ => None,
            },
        )?;
        if let Some(made) = replayed {
            return Ok(made);
        }

        let mut line = own_line(&tx, project, &name)?;
        let version = match number {
            Some(number) => find_version(&tx, &line, number.get())?,
            None => versions(&tx, line.id)?
                .into_iter()
                .find(|version| version.number < line.current)
                .ok_or_else(|| {
                    StoreError::conflict(format!(
                        "image {} has no version before {}",
                        line.name, line.current
                    ))
                })?,
        };
        line.current = version.number;
        put_line(&tx, &line)?;
        let made = line.tagged(&version);
        let receipt = Receipt::Rollback {
            asked: request.image.clone(),
            made: made.clone(),
        };
        receipts::insert(
            &tx,
            scope,
            RequestKind::Image,
            request.request_id,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(made)
    }

    // Lets others use every version of the name, or takes that back.
    pub fn share_image(&mut self, name: &str, share: Share) -> Result<NamedImage> {
        let name = name.parse::<ImageSelector>()?.into_name()?;
        let project = self.project();
        let tx = self.connection.write()?;
        let mut line = own_line(&tx, project, &name)?;
        line.share = share;
        put_line(&tx, &line)?;
        let current = current_version(&tx, &line)?;
        tx.commit()?;
        Ok(line.describe(false, current))
    }
}

#[cfg(test)]
mod tests;
