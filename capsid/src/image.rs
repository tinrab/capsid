use std::{
    collections::BTreeMap,
    error::Error as StdError,
    fs::{self, File},
    io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use capsid_client::Client;
use capsid_host::{IMAGE_MANIFEST, StateLayout};
use capsid_model::{
    ARCHITECTURE, Category, InstanceSpec, RunSpec, Runtime, validate_process_input,
    validate_secret_bindings,
};
use capsid_protocol::{ContentDigest, DigestError, image::ImageFailure, read_bounded};
use capsid_vmm::{Artifact, ArtifactError, ContainerImage, ManagementRuntime};
use serde::{Deserialize, Serialize};

use crate::{
    error::{self, io_category},
    storage::{ManifestSpec, ObjectSpec, Writer},
};

pub const FIRECRACKER_VERSION: &str = "1.17.0";

pub(crate) const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

const MANIFEST_SCHEMA: u32 = 3;

const CONTAINER_SCHEMA: u32 = 2;

#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("{path}")]
    Io { path: PathBuf, source: io::Error },

    #[error("prepared image artifact path must equal its content identity")]
    Uncached,

    #[error("prepared image manifest exceeds 64 KiB")]
    TooLarge,

    #[error("prepared image manifest content ID does not match")]
    ManifestDigest,

    #[error("unsupported prepared image manifest, architecture, runtime, or Firecracker version")]
    Unsupported,

    #[error("unsupported container manifest or architecture")]
    UnsupportedContainer,

    #[error("prepared image has an empty application executable")]
    EmptyExecutable,

    #[error("the prepared image is for the {0} runtime")]
    Runtime(Runtime),

    #[error("invalid prepared image manifest")]
    Json(#[from] serde_json::Error),

    #[error("invalid prepared image digest")]
    Digest(#[from] DigestError),

    #[error("invalid prepared image process")]
    Protocol(#[from] capsid_protocol::Error),

    #[error("invalid prepared image process")]
    Model(#[from] capsid_model::Error),

    #[error(transparent)]
    Artifact(#[from] ArtifactError),

    #[error(transparent)]
    Archive(#[from] capsid_image::Error),

    #[error(transparent)]
    Failure(#[from] ImageFailure),
}

impl ImageError {
    pub(crate) fn category(&self) -> Category {
        match self {
            Self::Io { source, .. } | Self::Artifact(ArtifactError::Io { source, .. }) => {
                io_category(source)
            }
            Self::Model(error) => error.category(),
            Self::Archive(error) => Category::from_failure(error.category()),
            Self::Failure(failure) => Category::from_failure(failure.category),
            _ => Category::InvalidInput,
        }
    }

    // The wrapped error of a transparent variant, so error chains reach it.
    pub(crate) fn inner(&self) -> &(dyn StdError + 'static) {
        match self {
            Self::Artifact(error) => error,
            Self::Archive(error) => error,
            Self::Failure(failure) => failure,
            error => error,
        }
    }
}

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
    process: capsid_protocol::ProcessSettings,
}

pub fn transfer_manifest(
    [kernel, runtime, application]: [&Artifact; 3],
    argv: Vec<String>,
    env: BTreeMap<String, String>,
    process: capsid_protocol::ProcessSettings,
) -> Result<Vec<u8>, ImageError> {
    serde_json::to_vec(&Manifest {
        schema_version: MANIFEST_SCHEMA,
        architecture: ARCHITECTURE.to_owned(),
        guest_protocol_version: capsid_protocol::VERSION,
        firecracker_version: FIRECRACKER_VERSION.to_owned(),
        kernel: kernel.transport(),
        runtime: runtime.transport(),
        application: application.transport(),
        argv,
        env,
        process,
    })
    .map_err(ImageError::from)
}

#[cfg(test)]
pub(crate) fn test_manifest(
    path: &str,
    digest: &ContentDigest,
    size_bytes: u64,
    argv: &str,
) -> Vec<u8> {
    let artifact = || Artifact {
        path: path.into(),
        digest: digest.clone(),
        size_bytes,
    };
    serde_json::to_vec(&Manifest {
        schema_version: MANIFEST_SCHEMA,
        architecture: ARCHITECTURE.to_owned(),
        guest_protocol_version: capsid_protocol::VERSION,
        firecracker_version: FIRECRACKER_VERSION.to_owned(),
        kernel: artifact(),
        runtime: artifact(),
        application: artifact(),
        argv: vec![argv.to_owned()],
        env: BTreeMap::new(),
        process: Default::default(),
    })
    .unwrap_or_default()
}

#[derive(Debug, Clone)]
pub struct PreparedImage {
    pub kernel: Artifact,

    pub runtime: Artifact,

    pub application: Artifact,

    pub argv: Vec<String>,

    pub env: BTreeMap<String, String>,

    pub process: capsid_protocol::ProcessSettings,
}

impl PreparedImage {
    pub(crate) fn with_management_runtime(&self, runtime: &ManagementRuntime) -> Self {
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

    pub fn open(root: &Path, id: &ContentDigest) -> Result<Self, ImageError> {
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

    // Uploads a prepared image directory to the daemon, artifacts first.
    pub async fn import(client: &Client, path: &Path) -> error::Result<(ContentDigest, Self)> {
        let image = Self::load(path)?;
        for artifact in [&image.kernel, &image.runtime, &image.application] {
            client
                .upload_artifact(&artifact.digest, &artifact.path, artifact.size_bytes)
                .await?;
        }

        let id = client
            .publish_prepared_image(image.transfer_manifest()?)
            .await?;
        Ok((id, image))
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ContainerManifest {
    schema_version: u32,
    architecture: String,
    manifest: ContentDigest,
    archive: Artifact,
}

pub(crate) fn container_manifest(
    manifest: &ContentDigest,
    archive: &Artifact,
) -> Result<Vec<u8>, ImageError> {
    serde_json::to_vec(&ContainerManifest {
        schema_version: CONTAINER_SCHEMA,
        architecture: ARCHITECTURE.to_owned(),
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
            Self::Container(_) => Runtime::Docker,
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

pub(crate) fn read_manifest(path: &Path) -> io::Result<Vec<u8>> {
    read_bounded(File::open(path)?, MAX_MANIFEST_BYTES)
}

fn read_manifest_file(path: &Path) -> Result<Vec<u8>, ImageError> {
    read_manifest(path).map_err(|error| match error.kind() {
        io::ErrorKind::FileTooLarge => ImageError::TooLarge,
        _ => io_error(path)(error),
    })
}

pub(crate) fn check_prepared(
    state: &Path,
    id: &ContentDigest,
    runtime: Runtime,
) -> Result<(), ImageError> {
    let prepared = Prepared::parse(&read_manifest_file(&state.image(id).manifest())?)?;
    if prepared.runtime() != runtime {
        return Err(ImageError::Runtime(prepared.runtime()));
    }
    Ok(())
}

pub(crate) fn container_image(
    state: &Path,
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

pub(crate) fn cache_objects(path: &Path) -> Result<Vec<ObjectSpec>, ImageError> {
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

pub(crate) fn management_runtime(
    root: &Path,
    bytes: &[u8],
) -> Result<ManagementRuntime, ImageError> {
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
        || manifest.firecracker_version != FIRECRACKER_VERSION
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

pub fn process_defaults(
    defaults: &capsid_protocol::image::ImageDefaults,
) -> Result<capsid_protocol::ProcessSettings, ImageError> {
    let settings = capsid_protocol::ProcessSettings {
        user: defaults.user.clone(),
        working_directory: defaults.working_directory.clone(),
        stop_signal: defaults.stop_signal.parse()?,
        readiness: None,
    };
    settings.validate()?;
    Ok(settings)
}

pub fn resolve_run(
    input: &RunSpec,
    prepared: &ContentDigest,
    defaults: &capsid_protocol::image::ImageDefaults,
) -> Result<InstanceSpec, ImageError> {
    let launch = &input.launch;
    let mut process = process_defaults(defaults)?;
    process.readiness = launch.readiness.clone();
    if let Some(value) = &launch.user {
        process.user.clone_from(value);
    }

    if let Some(value) = &launch.working_directory {
        process.working_directory.clone_from(value);
    }

    if let Some(signal) = launch.stop_signal {
        process.stop_signal = signal;
    }

    process.validate()?;
    validate_secret_bindings(&launch.secret_environment, &launch.environment)?;
    let mut environment = defaults.environment.clone();
    environment.retain(|name, _| !launch.secret_environment.contains_key(name));
    environment.extend(launch.environment.clone());
    Ok(InstanceSpec {
        name: input.name.clone(),
        image: prepared.clone(),
        argv: defaults.resolve_argv(&launch.argv, launch.entrypoint.as_deref()),
        environment,
        secret_environment: launch.secret_environment.clone(),
        process,
        restart: launch.restart,
        lifetime_ms: launch.lifetime_ms,
        auto_remove: input.auto_remove,
        workspaces: Vec::new(),
        mounts: Vec::new(),
        bundles: launch.bundles.clone(),
        template: None,
        published_ports: launch.published_ports.clone(),
        private_network: launch.private_network.clone(),
        egress: launch.egress,
        ledgers: launch.ledgers.clone(),
        children: launch.children.clone(),
        resources: launch.resources.clone(),
        runtime: launch.runtime,
        isolation: launch.isolation,
    })
}

pub(crate) fn transfer_objects(
    id: &ContentDigest,
    bytes: &[u8],
) -> Result<Vec<ObjectSpec>, ImageError> {
    let manifest = transport_manifest(id, bytes)?;
    let mut objects = BTreeMap::new();
    for artifact in manifest.artifacts() {
        objects.insert(artifact.digest.clone(), object(artifact));
    }
    Ok(objects.into_values().collect())
}

pub fn import_manifest(
    root: &Path,
    id: &ContentDigest,
    bytes: &[u8],
    publication: &Writer,
) -> Result<(), ImageError> {
    let manifest = transport_manifest(id, bytes)?;
    let destination = root.image(id);
    if destination.exists() {
        let path = destination.manifest();
        if ContentDigest::of(&read_manifest_file(&path)?) != *id {
            return Err(ImageError::ManifestDigest);
        }
        return verify_prepared(&manifest, &destination);
    }

    let staging = publication
        .staging()
        .map_err(|source| io_error(root)(source.into_io()))?
        .join("image");
    let build = (|| -> io::Result<()> {
        fs::create_dir(&staging)?;
        for artifact in manifest.artifacts() {
            let target = staging.join(&artifact.path);
            if !target.exists() {
                fs::hard_link(root.artifact(&artifact.digest), target)?;
            }
        }

        let path = staging.join(IMAGE_MANIFEST);
        fs::write(&path, bytes)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o444))?;
        File::open(&path)?.sync_all()?;
        capsid_host::sync_directory(&staging)?;
        Ok(())
    })();
    let result = build
        .map_err(io_error(&staging))
        .and_then(|()| verify_prepared(&manifest, &staging));
    if let Err(error) = result {
        let _ = fs::remove_dir_all(&staging);
        return Err(error);
    }

    publication
        .publish_manifest(id, &staging)
        .map_err(|source| io_error(&destination)(source.into_io()))?;
    verify_prepared(&manifest, &destination)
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
    if bytes.len() as u64 > MAX_MANIFEST_BYTES || ContentDigest::of(bytes) != *id {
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

pub(crate) fn manifest_requirements(
    id: &ContentDigest,
    bytes: &[u8],
) -> Result<(Vec<ObjectSpec>, ManifestSpec), ImageError> {
    let manifest = transport_manifest(id, bytes)?;
    let objects = manifest.artifacts().into_iter().map(object).collect();
    Ok((
        objects,
        ManifestSpec {
            digest: id.clone(),
            bytes: bytes.len() as u64,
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
    use super::*;
    use crate::testing::Result;

    fn fixture(root: &Path) -> Result<PathBuf> {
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
            firecracker_version: FIRECRACKER_VERSION.to_owned(),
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
    fn test_transport_objects_keep_sha256_identities_and_deduplicate_shared_content() -> Result {
        let root = tempfile::tempdir()?;
        let path = fixture(root.path())?;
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
            &manifest,
            &Artifact::cached(ContentDigest::from_hex(&"b".repeat(64))?, 42),
        )?;
        let id = ContentDigest::of(&bytes);
        let objects = transfer_objects(&id, &bytes)?;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].digest.hex(), "b".repeat(64));
        assert_eq!(objects[0].bytes, 42);
        let root = tempfile::tempdir()?;
        let directory = root.path().image(&id);
        fs::create_dir_all(&directory)?;
        fs::write(directory.manifest(), &bytes)?;
        check_prepared(root.path(), &id, Runtime::Docker)?;
        assert!(check_prepared(root.path(), &id, Runtime::Firecracker).is_err());
        assert!(PreparedImage::load(&directory.manifest()).is_err());
        Ok(())
    }

    #[test]
    fn test_manifest_check_does_not_open_artifacts_but_full_loading_still_requires_them() -> Result
    {
        let root = tempfile::tempdir()?;
        let path = fixture(root.path())?;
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
        let path = fixture(root.path())?;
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
        let path = fixture(root.path())?;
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
        let path = fixture(root.path())?;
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
        let path = fixture(root.path())?;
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
        let path = fixture(root.path())?;
        let mut manifest: Manifest = serde_json::from_slice(&fs::read(&path)?)?;
        manifest.kernel.path = "../data".into();
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        assert!(matches!(
            PreparedImage::load(&path),
            Err(ImageError::Artifact(ArtifactError::Path))
        ));
        Ok(())
    }

    #[test]
    fn test_management_artifacts_copy_across_filesystems_and_reject_changed_bytes() -> Result {
        let input = tempfile::tempdir()?;
        let output = tempfile::tempdir_in("/dev/shm")?;
        assert_ne!(
            std::os::unix::fs::MetadataExt::dev(&fs::metadata(input.path())?),
            std::os::unix::fs::MetadataExt::dev(&fs::metadata(output.path())?)
        );
        let path = input.path().join("runtime");
        let bytes = vec![0x5a; 256 * 1024];
        fs::write(&path, &bytes)?;
        let asset = Artifact {
            path: path.clone(),
            digest: ContentDigest::of(&bytes),
            size_bytes: bytes.len() as u64,
        };
        asset.install(&output.path().join("verified"))?;
        assert_eq!(fs::read(output.path().join("verified"))?, bytes);
        fs::write(&path, vec![0x6b; bytes.len()])?;
        assert!(asset.install(&output.path().join("changed")).is_err());
        Ok(())
    }
}
