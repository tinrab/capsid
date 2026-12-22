use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    os::unix::fs::PermissionsExt,
    path::Path,
};

use capsid_core::{len_u64, units::KIB};
use capsid_error::{ImageError, Result};
use capsid_host::{IMAGE_MANIFEST, StateRoot};
use capsid_model::{ARCHITECTURE, Runtime, image::ObjectSpec, versions};
use capsid_protocol::{ContentDigest, ProcessSettings, read_bounded, validate_process_input};
use capsid_runtime::{Artifact, docker::ContainerImage};
use serde::{Deserialize, Serialize};

use crate::{ManifestSpec, Writer};

pub const MAX_MANIFEST_BYTES: u64 = 64 * KIB;

fn io_error(path: &Path) -> impl FnOnce(io::Error) -> ImageError + '_ {
    move |source| ImageError::Io {
        path: path.to_owned(),
        source,
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema_version: u32,

    architecture: String,

    guest_protocol_version: u32,

    kernel: Artifact,

    runtime: Artifact,

    application: Artifact,

    argv: Vec<String>,

    env: BTreeMap<String, String>,

    process: ProcessSettings,
}

pub fn transfer_manifest(
    [kernel, runtime, application]: [&Artifact; 3],
    argv: Vec<String>,
    env: BTreeMap<String, String>,
    process: ProcessSettings,
) -> Result<Vec<u8>, ImageError> {
    Ok(encode_manifest(
        [
            kernel.transport(),
            runtime.transport(),
            application.transport(),
        ],
        argv,
        env,
        process,
    )?)
}

// Writes the artifacts' paths as given; a transferred manifest names them by digest.
pub(crate) fn encode_manifest(
    [kernel, runtime, application]: [Artifact; 3],
    argv: Vec<String>,
    env: BTreeMap<String, String>,
    process: ProcessSettings,
) -> serde_json::Result<Vec<u8>> {
    serde_json::to_vec(&Manifest {
        schema_version: versions::PREPARED_IMAGE,
        architecture: ARCHITECTURE.to_owned(),
        guest_protocol_version: capsid_protocol::VERSION,
        kernel,
        runtime,
        application,
        argv,
        env,
        process,
    })
}

#[derive(Debug, Clone)]
pub struct PreparedImage {
    pub kernel: Artifact,

    pub runtime: Artifact,

    pub application: Artifact,

    pub argv: Vec<String>,

    pub env: BTreeMap<String, String>,

    pub process: ProcessSettings,
}

impl PreparedImage {
    pub fn transfer_manifest(&self) -> Result<Vec<u8>, ImageError> {
        transfer_manifest(
            [&self.kernel, &self.runtime, &self.application],
            self.argv.clone(),
            self.env.clone(),
            self.process.clone(),
        )
    }

    pub fn open(root: &StateRoot, id: &ContentDigest) -> Result<Self, ImageError> {
        Self::load(&root.image(id).manifest())
    }

    pub fn load(path: &Path) -> Result<Self, ImageError> {
        let manifest = open_manifest(path, parse_manifest)?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let root = fs::canonicalize(parent).map_err(io_error(parent))?;
        Ok(Self {
            kernel: verify_artifact(&root, &manifest.kernel)?,
            runtime: verify_artifact(&root, &manifest.runtime)?,
            application: verify_artifact(&root, &manifest.application)?,
            argv: manifest.argv,
            env: manifest.env,
            process: manifest.process,
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ContainerManifest {
    schema_version: u32,

    architecture: String,

    // Docker loads the archive as it is; gVisor unpacks it once for each
    // worker, and the host runtime once for each instance.
    runtime: Runtime,

    manifest: ContentDigest,

    archive: Artifact,
}

pub fn container_manifest(
    runtime: Runtime,
    manifest: &ContentDigest,
    archive: &Artifact,
) -> Result<Vec<u8>, ImageError> {
    if runtime == Runtime::Firecracker {
        return Err(ImageError::Unsupported);
    }

    serde_json::to_vec(&ContainerManifest {
        schema_version: versions::CONTAINER_IMAGE,
        architecture: ARCHITECTURE.to_owned(),
        runtime,
        manifest: manifest.clone(),
        archive: archive.transport(),
    })
    .map_err(ImageError::from)
}

enum Prepared {
    Vm(Box<Manifest>),
    Container(ContainerManifest),
}

impl Prepared {
    fn parse(bytes: &[u8]) -> Result<Self, ImageError> {
        if let Ok(container) = serde_json::from_slice::<ContainerManifest>(bytes) {
            if container.schema_version != versions::CONTAINER_IMAGE
                || container.architecture != ARCHITECTURE
            {
                return Err(ImageError::UnsupportedContainer);
            }
            return Ok(Self::Container(container));
        }
        parse_manifest(bytes).map(|manifest| Self::Vm(Box::new(manifest)))
    }

    fn runtime(&self) -> Runtime {
        match self {
            Self::Vm(_) => Runtime::Firecracker,
            Self::Container(container) => container.runtime,
        }
    }

    fn artifacts(&self) -> Vec<&Artifact> {
        match self {
            Self::Vm(manifest) => vec![&manifest.kernel, &manifest.runtime, &manifest.application],
            Self::Container(manifest) => vec![&manifest.archive],
        }
    }
}

fn object(artifact: &Artifact) -> ObjectSpec {
    ObjectSpec {
        digest: artifact.digest.clone(),
        bytes: artifact.size_bytes,
    }
}

pub fn read_manifest(path: &Path) -> io::Result<Vec<u8>> {
    read_bounded(File::open(path)?, MAX_MANIFEST_BYTES)
}

fn read_manifest_file(path: &Path) -> Result<Vec<u8>, ImageError> {
    read_manifest(path).map_err(|error| match error.kind() {
        io::ErrorKind::FileTooLarge => ImageError::TooLarge,
        _ => io_error(path)(error),
    })
}

// The host wrote the file, so one that doesn't parse is damaged and not a bad
// request, unlike a manifest that a peer sends.
fn open_manifest<T>(
    path: &Path,
    parse: impl FnOnce(&[u8]) -> Result<T, ImageError>,
) -> Result<T, ImageError> {
    parse(&read_manifest_file(path)?).map_err(|error| match error {
        ImageError::Json(source) => ImageError::Damaged {
            path: path.to_owned(),
            source,
        },
        error => error,
    })
}

pub fn check_prepared(
    state: &StateRoot,
    id: &ContentDigest,
    runtime: Runtime,
) -> Result<(), ImageError> {
    let prepared = open_manifest(&state.image(id).manifest(), Prepared::parse)?;
    if prepared.runtime() != runtime {
        return Err(ImageError::Runtime(prepared.runtime()));
    }
    Ok(())
}

pub fn container_image(
    state: &StateRoot,
    id: &ContentDigest,
) -> Result<ContainerImage, ImageError> {
    let directory = state.image(id);
    match open_manifest(&directory.manifest(), Prepared::parse)? {
        Prepared::Container(container) => Ok(ContainerImage {
            manifest: container.manifest,
            archive: directory.join(container.archive.digest.hex()),
        }),
        Prepared::Vm(_) => Err(ImageError::Runtime(Runtime::Firecracker)),
    }
}

pub fn cache_objects(path: &Path) -> Result<Vec<ObjectSpec>, ImageError> {
    let manifest = open_manifest(path, parse_manifest)?;
    [manifest.kernel, manifest.runtime, manifest.application]
        .iter()
        .map(cache_object)
        .collect()
}

fn cache_object(artifact: &Artifact) -> Result<ObjectSpec, ImageError> {
    if !artifact.is_cached() {
        return Err(ImageError::Uncached);
    }
    Ok(object(artifact))
}

fn parse_manifest(bytes: &[u8]) -> Result<Manifest, ImageError> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.schema_version != versions::PREPARED_IMAGE
        || manifest.guest_protocol_version != capsid_protocol::VERSION
        || manifest.architecture != ARCHITECTURE
    {
        return Err(ImageError::Unsupported);
    }

    if manifest.argv.first().is_some_and(String::is_empty) {
        return Err(ImageError::EmptyExecutable);
    }

    validate_process_input(&manifest.argv, &manifest.env)?;

    manifest.process.validate()?;
    Ok(manifest)
}

pub fn transfer_objects(id: &ContentDigest, bytes: &[u8]) -> Result<Vec<ObjectSpec>, ImageError> {
    let manifest = transport_manifest(id, bytes)?;
    let mut objects = BTreeMap::new();
    for artifact in manifest.artifacts() {
        objects.insert(artifact.digest.clone(), object(artifact));
    }
    Ok(objects.into_values().collect())
}

pub fn import_manifest(
    root: &StateRoot,
    id: &ContentDigest,
    bytes: &[u8],
    publication: &Writer,
) -> Result<()> {
    let manifest = transport_manifest(id, bytes)?;
    let destination = root.image(id);
    if destination.try_exists()? {
        let path = destination.manifest();
        if ContentDigest::of(&read_manifest_file(&path)?) != *id {
            return Err(ImageError::ManifestDigest.into());
        }
        return Ok(verify_prepared(&manifest, &destination)?);
    }

    let staging = publication.image_staging()?;
    // Each error names the file that failed: a missing cached artifact is
    // the usual cause, not the staging directory.
    let build = (|| -> Result<(), ImageError> {
        fs::create_dir(&staging).map_err(io_error(&staging))?;
        for artifact in manifest.artifacts() {
            let target = staging.join(&artifact.path);
            if !target.try_exists().map_err(io_error(&target))? {
                let source = root.artifact(&artifact.digest);
                fs::hard_link(&source, &target).map_err(io_error(&source))?;
            }
        }

        let path = staging.join(IMAGE_MANIFEST);
        write_manifest(&path, bytes).map_err(io_error(&path))?;
        capsid_host::sync_directory(&staging).map_err(io_error(&staging))
    })();
    let result = build.and_then(|()| verify_prepared(&manifest, &staging));
    if let Err(error) = result {
        // The writer's staging directory goes with its lease, so a failed
        // removal only keeps the space until then; the build error matters.
        let _ = fs::remove_dir_all(&staging);
        return Err(error.into());
    }

    publication.publish_manifest(id, &staging)?;
    Ok(verify_prepared(&manifest, &destination)?)
}

fn write_manifest(path: &Path, bytes: &[u8]) -> io::Result<()> {
    fs::write(path, bytes)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o444))?;
    File::open(path)?.sync_all()
}

fn verify_prepared(manifest: &Prepared, directory: &Path) -> Result<(), ImageError> {
    match manifest {
        Prepared::Vm(_) => PreparedImage::load(&directory.join(IMAGE_MANIFEST)).map(drop),
        Prepared::Container(container) => {
            let root = fs::canonicalize(directory).map_err(io_error(directory))?;
            verify_artifact(&root, &container.archive).map(drop)
        }
    }
}

fn transport_manifest(id: &ContentDigest, bytes: &[u8]) -> Result<Prepared, ImageError> {
    if len_u64(bytes.len()) > MAX_MANIFEST_BYTES || ContentDigest::of(bytes) != *id {
        return Err(ImageError::ManifestDigest);
    }

    let manifest = Prepared::parse(bytes)?;
    if manifest
        .artifacts()
        .iter()
        .any(|artifact| !artifact.is_cached())
    {
        return Err(ImageError::Uncached);
    }
    Ok(manifest)
}

pub fn manifest_requirements(
    id: &ContentDigest,
    bytes: &[u8],
) -> Result<(Vec<ObjectSpec>, ManifestSpec), ImageError> {
    let manifest = transport_manifest(id, bytes)?;
    let objects = manifest.artifacts().into_iter().map(object).collect();
    Ok((
        objects,
        ManifestSpec {
            digest: id.clone(),
            bytes: len_u64(bytes.len()),
        },
    ))
}

fn verify_artifact(root: &Path, artifact: &Artifact) -> Result<Artifact, ImageError> {
    let resolved = artifact.resolve(root)?;
    resolved.verify()?;
    Ok(resolved)
}

pub fn file_digest(path: &Path) -> Result<ContentDigest, ImageError> {
    File::open(path)
        .and_then(ContentDigest::read)
        .map_err(io_error(path))
}

#[cfg(test)]
mod tests;
