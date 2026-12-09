use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    os::unix::fs::PermissionsExt,
    path::Path,
};

use capsid_core::len_u64;
use capsid_error::{ImageError, Result};
use capsid_host::{IMAGE_MANIFEST, StateRoot};
use capsid_model::{ARCHITECTURE, Runtime, image::ObjectSpec};
use capsid_protocol::{ContentDigest, ProcessSettings, read_bounded, validate_process_input};
use capsid_runtime::{Artifact, ManagementRuntime, docker::ContainerImage, firecracker};
use serde::{Deserialize, Serialize};

use crate::{ManifestSpec, Writer};

pub const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

const MANIFEST_SCHEMA: u32 = 3;

const CONTAINER_SCHEMA: u32 = 3;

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
    firecracker_version: String,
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
        schema_version: MANIFEST_SCHEMA,
        architecture: ARCHITECTURE.to_owned(),
        guest_protocol_version: capsid_protocol::VERSION,
        firecracker_version: firecracker::VERSION.to_owned(),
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
    pub fn with_management_runtime(&self, runtime: &ManagementRuntime) -> Self {
        let mut image = self.clone();
        image.kernel = runtime.kernel.clone();
        image.runtime = runtime.runtime.clone();
        image
    }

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
        let manifest = parse_manifest(&read_manifest_file(path)?)?;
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
    // Docker loads the archive as it is; the host runtime unpacks it into a
    // directory for each instance.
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
        schema_version: CONTAINER_SCHEMA,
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
            if container.schema_version != CONTAINER_SCHEMA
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

pub fn check_prepared(
    state: &StateRoot,
    id: &ContentDigest,
    runtime: Runtime,
) -> Result<(), ImageError> {
    let prepared = Prepared::parse(&read_manifest_file(&state.image(id).manifest())?)?;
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
    match Prepared::parse(&read_manifest_file(&directory.manifest())?)? {
        Prepared::Container(container) => Ok(ContainerImage {
            manifest: container.manifest,
            archive: directory.join(container.archive.digest.hex()),
        }),
        Prepared::Vm(_) => Err(ImageError::Runtime(Runtime::Firecracker)),
    }
}

pub fn cache_objects(path: &Path) -> Result<Vec<ObjectSpec>, ImageError> {
    let manifest = parse_manifest(&read_manifest_file(path)?)?;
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

pub fn management_runtime(root: &Path, bytes: &[u8]) -> Result<ManagementRuntime, ImageError> {
    let manifest = parse_manifest(bytes)?;
    let root = fs::canonicalize(root).map_err(io_error(root))?;
    let resolve = |artifact: &Artifact| {
        cache_object(artifact)?;
        Ok::<_, ImageError>(artifact.resolve(&root)?)
    };
    Ok(ManagementRuntime {
        kernel: resolve(&manifest.kernel)?,
        runtime: resolve(&manifest.runtime)?,
    })
}

fn parse_manifest(bytes: &[u8]) -> Result<Manifest, ImageError> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    if manifest.schema_version != MANIFEST_SCHEMA
        || manifest.guest_protocol_version != capsid_protocol::VERSION
        || manifest.architecture != ARCHITECTURE
        || manifest.firecracker_version != firecracker::VERSION
    {
        return Err(ImageError::Unsupported);
    }

    if manifest.argv.first().is_some_and(|value| value.is_empty()) {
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
    if destination.exists() {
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
            if !target.exists() {
                let source = root.artifact(&artifact.digest);
                fs::hard_link(&source, target).map_err(io_error(&source))?;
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
mod tests {
    use std::path::PathBuf;

    use capsid_core::testing::Result;
    use capsid_model::TransferId;
    use capsid_runtime::ArtifactError;

    use super::*;
    use crate::{WriterKind, testing};

    fn fixture(root: &StateRoot) -> Result<PathBuf> {
        let path = root.join("data");
        fs::write(&path, b"trusted test fixture")?;
        let digest = file_digest(&path)?;
        let artifact = || Artifact {
            path: "data".into(),
            digest: digest.clone(),
            size_bytes: 20,
        };
        let manifest = Manifest {
            schema_version: MANIFEST_SCHEMA,
            architecture: ARCHITECTURE.to_owned(),
            guest_protocol_version: capsid_protocol::VERSION,
            firecracker_version: firecracker::VERSION.to_owned(),
            kernel: artifact(),
            runtime: artifact(),
            application: artifact(),
            argv: vec!["/app/hello".to_owned()],
            env: BTreeMap::new(),
            process: Default::default(),
        };
        let path = root.join("prepared.json");
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        Ok(path)
    }

    #[test]
    fn test_import_names_the_cached_artifact_it_could_not_link() -> Result {
        let root = tempfile::tempdir()?;
        let cache = testing::configure(&StateRoot::new(root.path()), None)?;
        let content = b"never written to the cache";
        let digest = ContentDigest::of(content);
        let bytes = testing::manifest(digest.hex(), &digest, len_u64(content.len()), "/app")?;
        let id = ContentDigest::of(&bytes);
        let (objects, metadata) = manifest_requirements(&id, &bytes)?;
        let writer = cache.reserve(
            TransferId::new(),
            objects,
            Some(metadata),
            WriterKind::Transfer,
        )?;
        let error = import_manifest(&StateRoot::new(root.path()), &id, &bytes, &writer)
            .err()
            .ok_or("import succeeded without its artifact")?;
        assert!(
            matches!(
                &error,
                capsid_error::Error::Image(ImageError::Io { path, .. })
                    if *path == StateRoot::new(root.path()).artifact(&digest)
            ),
            "{error:?}"
        );
        Ok(())
    }

    #[test]
    fn test_transport_objects_keep_sha256_identities_and_deduplicate_shared_content() -> Result {
        let root = tempfile::tempdir()?;
        let path = fixture(&StateRoot::new(root.path()))?;
        let prepared = PreparedImage::load(&path)?;
        let bytes = prepared.transfer_manifest()?;
        let id = ContentDigest::of(&bytes);
        let objects = transfer_objects(&id, &bytes)?;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].digest, prepared.kernel.digest);
        assert_eq!(objects[0].bytes, 20);
        assert!(transfer_objects(&ContentDigest::from_hex(&"0".repeat(64))?, &bytes).is_err());
        Ok(())
    }

    #[test]
    fn test_container_manifests_transfer_only_their_archive_and_name_their_runtime() -> Result {
        let manifest: ContentDigest = format!("sha256:{}", "a".repeat(64)).parse()?;
        let bytes = container_manifest(
            Runtime::Docker,
            &manifest,
            &Artifact::cached(ContentDigest::from_hex(&"b".repeat(64))?, 42),
        )?;
        let id = ContentDigest::of(&bytes);
        let objects = transfer_objects(&id, &bytes)?;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].digest.hex(), "b".repeat(64));
        assert_eq!(objects[0].bytes, 42);
        let root = tempfile::tempdir()?;
        let directory = StateRoot::new(root.path()).image(&id);
        fs::create_dir_all(&directory)?;
        fs::write(directory.manifest(), &bytes)?;
        check_prepared(&StateRoot::new(root.path()), &id, Runtime::Docker)?;
        assert!(check_prepared(&StateRoot::new(root.path()), &id, Runtime::Firecracker).is_err());
        assert!(check_prepared(&StateRoot::new(root.path()), &id, Runtime::Host).is_err());
        let host = container_manifest(
            Runtime::Host,
            &manifest,
            &Artifact::cached(ContentDigest::from_hex(&"b".repeat(64))?, 42),
        )?;
        assert_ne!(ContentDigest::of(&host), id);
        assert!(PreparedImage::load(&directory.manifest()).is_err());
        Ok(())
    }

    #[test]
    fn test_manifest_check_does_not_open_artifacts_but_full_loading_still_requires_them() -> Result
    {
        let root = tempfile::tempdir()?;
        let path = fixture(&StateRoot::new(root.path()))?;
        fs::remove_file(root.path().join("data"))?;
        parse_manifest(&read_manifest_file(&path)?)?;
        assert!(matches!(
            PreparedImage::load(&path),
            Err(ImageError::Artifact(ArtifactError::Io { .. }))
        ));
        Ok(())
    }

    #[test]
    fn test_management_admission_reads_metadata_and_boot_still_rejects_corrupt_bytes() -> Result {
        let root = tempfile::tempdir()?;
        let path = fixture(&StateRoot::new(root.path()))?;
        let image = PreparedImage::load(&path)?;
        let bytes = image.transfer_manifest()?;
        fs::write(&path, &bytes)?;
        fs::rename(
            root.path().join("data"),
            root.path().join(image.kernel.digest.hex()),
        )?;
        let runtime = management_runtime(root.path(), &bytes)?;
        assert_eq!(runtime.kernel.digest, image.kernel.digest);
        assert_eq!(runtime.kernel.size_bytes, image.kernel.size_bytes);
        runtime.kernel.verify()?;
        PreparedImage::load(&path)?;
        fs::write(&runtime.kernel.path, b"changed test fixture")?;
        management_runtime(root.path(), &bytes)?;
        assert!(runtime.kernel.verify().is_err());
        assert!(PreparedImage::load(&path).is_err());
        Ok(())
    }

    #[test]
    fn test_management_metadata_refuses_artifact_symlinks_outside_its_cached_directory() -> Result {
        let root = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let path = fixture(&StateRoot::new(root.path()))?;
        let image = PreparedImage::load(&path)?;
        let bytes = image.transfer_manifest()?;
        fs::rename(root.path().join("data"), outside.path().join("data"))?;
        std::os::unix::fs::symlink(
            outside.path().join("data"),
            root.path().join(image.kernel.digest.hex()),
        )?;
        assert!(matches!(
            management_runtime(root.path(), &bytes),
            Err(ImageError::Artifact(ArtifactError::Escape))
        ));
        Ok(())
    }

    #[test]
    fn test_management_metadata_rejects_paths_outside_the_named_content_identity() -> Result {
        let root = tempfile::tempdir()?;
        let path = fixture(&StateRoot::new(root.path()))?;
        let image = PreparedImage::load(&path)?;
        fs::write(&path, image.transfer_manifest()?)?;
        let mut manifest = parse_manifest(&read_manifest_file(&path)?)?;
        manifest.kernel.path = "../data".into();
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        assert!(matches!(
            management_runtime(root.path(), &serde_json::to_vec(&manifest)?),
            Err(ImageError::Uncached)
        ));
        Ok(())
    }

    #[test]
    fn test_modified_artifact_is_rejected_before_use() -> Result {
        let root = tempfile::tempdir()?;
        let path = fixture(&StateRoot::new(root.path()))?;
        PreparedImage::load(&path)?;
        fs::write(root.path().join("data"), b"changed test fixture")?;
        assert!(matches!(
            PreparedImage::load(&path),
            Err(ImageError::Artifact(ArtifactError::Checksum { .. }))
        ));
        Ok(())
    }

    #[test]
    fn test_path_traversal_is_rejected_even_for_an_existing_file() -> Result {
        let root = tempfile::tempdir()?;
        let path = fixture(&StateRoot::new(root.path()))?;
        let mut manifest: Manifest = serde_json::from_slice(&fs::read(&path)?)?;
        manifest.kernel.path = "../data".into();
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        assert!(matches!(
            PreparedImage::load(&path),
            Err(ImageError::Artifact(ArtifactError::Path))
        ));
        Ok(())
    }
}
