//! Validation of trusted, locally prepared development artifacts.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read},
    path::{Component, Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Failure at the manifest or artifact boundary, before VM allocation.
#[derive(Debug, Error)]
pub enum ImageError {
    /// Manifest or artifact could not be read.
    #[error("{path}: {source}")]
    Io {
        /// File involved in the failure.
        path: PathBuf,
        /// Underlying filesystem error.
        source: io::Error,
    },
    /// Input is not a supported, complete manifest.
    #[error("invalid prepared image: {0}")]
    Invalid(String),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Artifact {
    path: PathBuf,
    sha256: String,
    size_bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    filesystem_template_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    volume_mount_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    readiness_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    egress_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    private_network_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tcp_forwarding_version: Option<u32>,
    schema_version: u32,
    architecture: String,
    guest_protocol_version: u32,
    firecracker_version: String,
    kernel: Artifact,
    runtime: Artifact,
    application: Artifact,
    argv: Vec<String>,
    env: BTreeMap<String, String>,
    process: cell_protocol::ProcessSettings,
}

/// A checksum-verified artifact within the prepared image directory.
#[derive(Debug, Clone)]
pub struct VerifiedArtifact {
    path: PathBuf,
    sha256: String,
    size_bytes: u64,
}

impl VerifiedArtifact {
    /// Canonical local input path. Copy and reverify it before boot to avoid input races.
    pub fn path(&self) -> &Path {
        &self.path
    }
    /// Expected content checksum.
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    /// Expected size, also checked before hashing.
    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }
}

/// A validated local image. This type does not imply that its contents are untrusted-safe.
#[derive(Debug, Clone)]
pub struct PreparedImage {
    /// Fresh filesystem-template identity initialization capability.
    pub filesystem_template_version: Option<u32>,
    /// Optional boot-time block-volume support in this pinned runtime.
    pub volume_mount_version: Option<u32>,
    /// Monitored readiness and publication gating in this pinned guest.
    pub readiness_version: Option<u32>,
    /// Guest boot-time network configuration capability.
    pub egress_version: Option<u32>,
    /// Private NIC and declared TCP services in this pinned runtime.
    pub private_network_version: Option<u32>,
    /// Separate TCP forwarding capability, absent in older prepared runtimes.
    pub tcp_forwarding_version: Option<u32>,
    /// Cell-compatible guest kernel.
    pub kernel: VerifiedArtifact,
    /// Guest management runtime, mounted read-only.
    pub runtime: VerifiedArtifact,
    /// Application filesystem, mounted read-only below a private overlay.
    pub application: VerifiedArtifact,
    /// Default application arguments.
    pub argv: Vec<String>,
    /// Default application environment.
    pub env: BTreeMap<String, String>,
    /// Default image-local process settings.
    pub process: cell_protocol::ProcessSettings,
}

impl PreparedImage {
    #[cfg(target_os = "linux")]
    pub(crate) fn with_management_runtime(
        &self,
        runtime: &crate::supervisor::ManagementRuntime,
    ) -> Self {
        let artifact = |asset: &crate::preparation::assets::Asset| VerifiedArtifact {
            path: asset.path.clone(),
            sha256: asset.sha256.clone(),
            size_bytes: asset.size_bytes,
        };
        let mut image = self.clone();
        image.kernel = artifact(&runtime.kernel);
        image.runtime = artifact(&runtime.runtime);
        image
    }
    /// Export a transport manifest referring to artifact content IDs, never client paths.
    pub fn transfer_manifest(&self) -> Result<Vec<u8>, ImageError> {
        let artifact = |value: &VerifiedArtifact| Artifact {
            path: value.sha256.clone().into(),
            sha256: value.sha256.clone(),
            size_bytes: value.size_bytes,
        };
        serde_json::to_vec(&Manifest {
            filesystem_template_version: self.filesystem_template_version,
            volume_mount_version: self.volume_mount_version,
            readiness_version: self.readiness_version,
            egress_version: self.egress_version,
            private_network_version: self.private_network_version,
            tcp_forwarding_version: self.tcp_forwarding_version,
            schema_version: 2,
            architecture: "x86_64".to_owned(),
            guest_protocol_version: cell_protocol::VERSION,
            firecracker_version: "1.17.0".to_owned(),
            kernel: artifact(&self.kernel),
            runtime: artifact(&self.runtime),
            application: artifact(&self.application),
            argv: self.argv.clone(),
            env: self.env.clone(),
            process: self.process.clone(),
        })
        .map_err(|e| ImageError::Invalid(e.to_string()))
    }
    /// Verify schema, compatibility, paths, sizes, and all artifact checksums.
    pub fn load(path: &Path) -> Result<Self, ImageError> {
        let manifest = read_manifest(path)?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let root = fs::canonicalize(parent).map_err(|source| ImageError::Io {
            path: parent.to_owned(),
            source,
        })?;
        Ok(Self {
            filesystem_template_version: manifest.filesystem_template_version,
            volume_mount_version: manifest.volume_mount_version,
            readiness_version: manifest.readiness_version,
            egress_version: manifest.egress_version,
            private_network_version: manifest.private_network_version,
            tcp_forwarding_version: manifest.tcp_forwarding_version,
            kernel: verify_artifact(&root, manifest.kernel)?,
            runtime: verify_artifact(&root, manifest.runtime)?,
            application: verify_artifact(&root, manifest.application)?,
            argv: manifest.argv,
            env: manifest.env,
            process: manifest.process,
        })
    }
}

/// Read declared CAS identities from bounded metadata without hashing artifact data.
pub(crate) fn cache_objects(path: &Path) -> Result<Vec<crate::storage::ObjectSpec>, ImageError> {
    let manifest = read_manifest(path)?;
    [manifest.kernel, manifest.runtime, manifest.application]
        .into_iter()
        .map(cache_object)
        .collect()
}

fn cache_object(artifact: Artifact) -> Result<crate::storage::ObjectSpec, ImageError> {
    if artifact.path != Path::new(&artifact.sha256) {
        return Err(ImageError::Invalid(
            "cached artifact path must equal its content identity".to_owned(),
        ));
    }
    Ok(crate::storage::ObjectSpec {
        digest: format!("sha256:{}", artifact.sha256)
            .parse()
            .map_err(ImageError::Invalid)?,
        bytes: artifact.size_bytes,
    })
}

/// Read cached runtime metadata without bulk artifact reads. The independent
/// supervisor verifies the bytes before copying or booting any artifact.
#[cfg(target_os = "linux")]
pub(crate) fn management_runtime(
    root: &Path,
    bytes: &[u8],
) -> Result<crate::supervisor::ManagementRuntime, ImageError> {
    let manifest = parse_manifest(bytes)?;
    let root = fs::canonicalize(root).map_err(|source| ImageError::Io {
        path: root.to_owned(),
        source,
    })?;
    let asset = |artifact| {
        let object = cache_object(artifact)?;
        let input = root.join(object.digest.hex());
        let path = fs::canonicalize(&input).map_err(|source| ImageError::Io {
            path: input,
            source,
        })?;
        if !path.starts_with(&root) {
            return Err(ImageError::Invalid(
                "management artifact symlink escapes its cached directory".into(),
            ));
        }
        let metadata = fs::metadata(&path).map_err(|source| ImageError::Io {
            path: path.clone(),
            source,
        })?;
        if !metadata.is_file() || object.bytes == 0 || metadata.len() != object.bytes {
            return Err(ImageError::Invalid(
                "management artifact size or file type does not match".into(),
            ));
        }
        Ok::<_, ImageError>(crate::preparation::assets::Asset {
            path,
            sha256: object.digest.hex().to_owned(),
            size_bytes: object.bytes,
        })
    };
    Ok(crate::supervisor::ManagementRuntime {
        kernel: asset(manifest.kernel)?,
        runtime: asset(manifest.runtime)?,
    })
}

/// Runtime features declared by schema-validated metadata, before artifact verification.
pub(crate) struct RuntimeCapabilities {
    /// Private networking is understood by the guest boot contract.
    pub private_network: bool,
    /// Declared TCP ports can be forwarded over vsock.
    pub tcp_forwarding: bool,
    /// Monitored readiness and publication gating are advertised.
    pub readiness: bool,
    /// Boot-time named block-volume attachment is advertised.
    pub volumes: bool,
}

/// Admission reads at most 64 KiB. The independent supervisor verifies artifacts before boot.
pub(crate) fn runtime_capabilities(path: &Path) -> Result<RuntimeCapabilities, ImageError> {
    let manifest = read_manifest(path)?;
    Ok(RuntimeCapabilities {
        tcp_forwarding: manifest.tcp_forwarding_version == Some(cell_protocol::forwarding::VERSION),
        private_network: manifest.private_network_version
            == Some(cell_protocol::PRIVATE_NETWORK_VERSION),
        readiness: manifest.readiness_version == Some(cell_protocol::readiness::VERSION),
        volumes: manifest.volume_mount_version == Some(cell_protocol::volume::VERSION),
    })
}

fn read_manifest(path: &Path) -> Result<Manifest, ImageError> {
    let mut input = File::open(path).map_err(|source| ImageError::Io {
        path: path.to_owned(),
        source,
    })?;
    let mut bytes = Vec::new();
    (&mut input)
        .take(64 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(|source| ImageError::Io {
            path: path.to_owned(),
            source,
        })?;
    if bytes.len() > 64 * 1024 {
        return Err(ImageError::Invalid("manifest exceeds 64 KiB".to_owned()));
    }
    parse_manifest(&bytes)
}

fn parse_manifest(bytes: &[u8]) -> Result<Manifest, ImageError> {
    let manifest: Manifest =
        serde_json::from_slice(bytes).map_err(|e| ImageError::Invalid(e.to_string()))?;
    if manifest
        .private_network_version
        .is_some_and(|v| v != cell_protocol::PRIVATE_NETWORK_VERSION)
    {
        return Err(ImageError::Invalid(
            "unsupported private network guest capability".into(),
        ));
    }
    if manifest
        .filesystem_template_version
        .is_some_and(|version| version != cell_protocol::FILESYSTEM_TEMPLATE_VERSION)
    {
        return Err(ImageError::Invalid(
            "unsupported fresh filesystem-template guest capability".into(),
        ));
    }
    if manifest
        .volume_mount_version
        .is_some_and(|version| version != cell_protocol::volume::VERSION)
        || manifest
            .egress_version
            .is_some_and(|v| v != cell_protocol::EGRESS_VERSION)
        || manifest
            .readiness_version
            .is_some_and(|v| v != cell_protocol::readiness::VERSION)
        || manifest.schema_version != 2
        || manifest
            .tcp_forwarding_version
            .is_some_and(|version| version != cell_protocol::forwarding::VERSION)
        || manifest.guest_protocol_version != cell_protocol::VERSION
        || manifest.architecture != "x86_64"
        || manifest.firecracker_version != "1.17.0"
    {
        return Err(ImageError::Invalid(
            "unsupported manifest, architecture, runtime, or Firecracker version".to_owned(),
        ));
    }
    if manifest.argv.len() > 128
        || manifest.argv.first().is_some_and(|value| value.is_empty())
        || manifest
            .argv
            .iter()
            .any(|s| s.len() > 4096 || s.contains('\0'))
        || manifest.env.len() > 128
        || manifest.env.iter().any(|(k, v)| {
            k.is_empty()
                || k.len() > 128
                || k.contains(['=', '\0'])
                || v.len() > 4096
                || v.contains('\0')
        })
    {
        return Err(ImageError::Invalid(
            "invalid application arguments or environment".to_owned(),
        ));
    }
    manifest
        .process
        .validate()
        .map_err(|error| ImageError::Invalid(error.to_string()))?;
    Ok(manifest)
}

/// Resolve preserved OCI process defaults into the supported guest launch contract.
pub fn process_defaults(
    defaults: &cell_image::ImageDefaults,
) -> Result<cell_protocol::ProcessSettings, ImageError> {
    let settings = cell_protocol::ProcessSettings {
        user: defaults.user.clone(),
        working_directory: defaults.working_directory.clone(),
        stop_signal: defaults
            .stop_signal
            .parse()
            .map_err(|error: io::Error| ImageError::Invalid(error.to_string()))?,
        readiness: None,
    };
    settings
        .validate()
        .map_err(|error| ImageError::Invalid(error.to_string()))?;
    Ok(settings)
}

/// Resolve named-image overrides once, before the controller commits creation.
pub fn resolve_run(
    input: &crate::domain::RunSpec,
    prepared: &str,
    defaults: &cell_image::ImageDefaults,
) -> Result<crate::domain::InstanceSpec, ImageError> {
    let mut process = process_defaults(defaults)?;
    process.readiness = input.readiness.clone();
    if let Some(value) = &input.user {
        process.user.clone_from(value);
    }
    if let Some(value) = &input.working_directory {
        process.working_directory.clone_from(value);
    }
    if let Some(signal) = input.stop_signal {
        process.stop_signal = signal;
    }
    process
        .validate()
        .map_err(|error| ImageError::Invalid(error.to_string()))?;
    let mut environment = defaults.environment.clone();
    crate::secrets::validate_bindings(&input.secret_environment, &input.environment)
        .map_err(|error| ImageError::Invalid(error.to_string()))?;
    environment.retain(|name, _| !input.secret_environment.contains_key(name));
    environment.extend(input.environment.clone());
    Ok(crate::domain::InstanceSpec {
        workspaces: Vec::new(),
        private_network: input.private_network.clone(),
        secret_environment: input.secret_environment.clone(),
        restart: input.restart,
        auto_remove: input.auto_remove,
        mounts: Vec::new(),
        egress: input.egress,
        published_ports: input.published_ports.clone(),
        name: input.name.clone(),
        image: prepared.to_owned(),
        argv: defaults.resolve_argv(&input.argv, input.entrypoint.as_deref()),
        env: environment,
        process,
        resources: input.resources.clone(),
    })
}

/// Verify a network content ID before using it as an owned filename.
pub fn valid_content_id(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Validate the local image alias grammar, independently of registry references.
pub fn validate_alias(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 128
        || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid local image alias",
        ));
    }
    Ok(())
}

/// Compute the immutable identity of a small manifest payload.
pub fn content_id(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Parse a content-identified prepared transport manifest into reserved objects.
#[cfg(target_os = "linux")]
pub(crate) fn transfer_objects(
    id: &str,
    bytes: &[u8],
) -> Result<Vec<crate::storage::ObjectSpec>, ImageError> {
    let manifest = transport_manifest(id, bytes)?;
    let mut objects = BTreeMap::new();
    for artifact in [manifest.kernel, manifest.runtime, manifest.application] {
        objects.insert(
            artifact.sha256.clone(),
            crate::storage::ObjectSpec {
                digest: format!("sha256:{}", artifact.sha256)
                    .parse()
                    .map_err(|e| ImageError::Invalid(format!("invalid artifact digest: {e}")))?,
                bytes: artifact.size_bytes,
            },
        );
    }
    Ok(objects.into_values().collect())
}

/// Import a manifest against previously uploaded, checksum-verified artifacts.
#[cfg(target_os = "linux")]
pub fn import_manifest(
    root: &Path,
    id: &str,
    bytes: &[u8],
    publication: &crate::storage::Writer,
) -> Result<PreparedImage, ImageError> {
    let manifest = transport_manifest(id, bytes)?;
    let destination = root.join("images").join(id);
    if destination.exists() {
        if cell_image::ContentDigest::read(
            File::open(destination.join("prepared.json"))
                .map_err(|source| ImageError::Io {
                    path: destination.clone(),
                    source,
                })?
                .take(64 * 1024 + 1),
        )
        .map_err(|source| ImageError::Io {
            path: destination.clone(),
            source,
        })?
        .hex()
            != id
        {
            return Err(ImageError::Invalid(
                "cached prepared manifest checksum mismatch".to_owned(),
            ));
        }
        return PreparedImage::load(&destination.join("prepared.json"));
    }
    let staging = publication
        .staging()
        .map_err(|source| ImageError::Io {
            path: root.to_owned(),
            source,
        })?
        .join("image");
    let build = (|| -> io::Result<()> {
        fs::create_dir(&staging)?;
        for artifact in [&manifest.kernel, &manifest.runtime, &manifest.application] {
            let target = staging.join(&artifact.sha256);
            if !target.exists() {
                fs::hard_link(root.join("artifacts").join(&artifact.sha256), target)?;
            }
        }
        let path = staging.join("prepared.json");
        fs::write(&path, bytes)?;
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o444))?;
        File::open(&path)?.sync_all()?;
        File::open(&staging)?.sync_all()?;
        Ok(())
    })();
    let result = build
        .map_err(|source| ImageError::Io {
            path: staging.clone(),
            source,
        })
        .and_then(|()| PreparedImage::load(&staging.join("prepared.json")));
    if let Err(error) = result {
        let _ = fs::remove_dir_all(&staging);
        return Err(error);
    }
    publication
        .publish_manifest(id, &staging)
        .map_err(|source| ImageError::Io {
            path: destination.clone(),
            source,
        })?;
    PreparedImage::load(&destination.join("prepared.json"))
}

fn transport_manifest(id: &str, bytes: &[u8]) -> Result<Manifest, ImageError> {
    if !valid_content_id(id) || bytes.len() > 64 * 1024 || content_id(bytes) != id {
        return Err(ImageError::Invalid(
            "manifest content ID does not match".to_owned(),
        ));
    }
    let manifest = parse_manifest(bytes)?;
    for artifact in [&manifest.kernel, &manifest.runtime, &manifest.application] {
        if !valid_content_id(&artifact.sha256) || artifact.path != Path::new(&artifact.sha256) {
            return Err(ImageError::Invalid(
                "transport artifacts must use their content IDs as paths".to_owned(),
            ));
        }
    }
    Ok(manifest)
}

/// Determine cache pins and publication bounds without reading artifact contents.
#[cfg(target_os = "linux")]
pub(crate) fn manifest_requirements(
    id: &str,
    bytes: &[u8],
) -> Result<
    (
        Vec<crate::storage::ObjectSpec>,
        crate::storage::ManifestSpec,
    ),
    ImageError,
> {
    let manifest = transport_manifest(id, bytes)?;
    let digest = |value: &str| {
        format!("sha256:{value}")
            .parse::<cell_image::ContentDigest>()
            .map_err(|error| ImageError::Invalid(error.to_string()))
    };
    let objects = [&manifest.kernel, &manifest.runtime, &manifest.application]
        .into_iter()
        .map(|artifact| {
            Ok(crate::storage::ObjectSpec {
                digest: digest(&artifact.sha256)?,
                bytes: artifact.size_bytes,
            })
        })
        .collect::<Result<Vec<_>, ImageError>>()?;
    Ok((
        objects,
        crate::storage::ManifestSpec {
            digest: digest(id)?,
            bytes: bytes.len() as u64,
        },
    ))
}

fn verify_artifact(root: &Path, artifact: Artifact) -> Result<VerifiedArtifact, ImageError> {
    if artifact.path.as_os_str().is_empty()
        || artifact
            .path
            .components()
            .any(|p| !matches!(p, Component::Normal(_)))
    {
        return Err(ImageError::Invalid(
            "artifact paths must stay within the prepared directory".to_owned(),
        ));
    }
    let input = root.join(&artifact.path);
    let path = fs::canonicalize(&input).map_err(|source| ImageError::Io {
        path: input,
        source,
    })?;
    if !path.starts_with(root) {
        return Err(ImageError::Invalid(
            "artifact symlink escapes the prepared directory".to_owned(),
        ));
    }
    let metadata = path.metadata().map_err(|source| ImageError::Io {
        path: path.clone(),
        source,
    })?;
    if !metadata.is_file() || artifact.size_bytes == 0 || metadata.len() != artifact.size_bytes {
        return Err(ImageError::Invalid(format!(
            "{}: artifact size or file type does not match",
            path.display()
        )));
    }
    if !cell_protocol::digest::is_sha256_hex_case_insensitive(&artifact.sha256) {
        return Err(ImageError::Invalid(
            "artifact checksum must be a SHA-256 hex digest".to_owned(),
        ));
    }
    let actual = checksum(&path)?;
    if actual != artifact.sha256.to_ascii_lowercase() {
        return Err(ImageError::Invalid(format!(
            "{}: checksum mismatch",
            path.display()
        )));
    }
    Ok(VerifiedArtifact {
        path,
        sha256: actual,
        size_bytes: artifact.size_bytes,
    })
}

/// Hash a regular artifact without loading an entire disk image into memory.
pub fn checksum(path: &Path) -> Result<String, ImageError> {
    let result = (|| -> io::Result<String> {
        let mut input = File::open(path)?;
        let mut hash = Sha256::new();
        let mut buffer = [0; 64 * 1024];
        loop {
            let count = input.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            hash.update(&buffer[..count]);
        }
        Ok(format!("{:x}", hash.finalize()))
    })();
    result.map_err(|source| ImageError::Io {
        path: path.to_owned(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(root: &Path) -> Result<PathBuf, Box<dyn std::error::Error>> {
        let path = root.join("data");
        fs::write(&path, b"trusted test fixture")?;
        let sha256 = checksum(&path)?;
        let artifact = || Artifact {
            path: "data".into(),
            sha256: sha256.clone(),
            size_bytes: 20,
        };
        let manifest = Manifest {
            filesystem_template_version: None,
            volume_mount_version: None,
            readiness_version: None,
            egress_version: None,
            private_network_version: None,
            tcp_forwarding_version: None,
            schema_version: 2,
            architecture: "x86_64".to_owned(),
            guest_protocol_version: cell_protocol::VERSION,
            firecracker_version: "1.17.0".to_owned(),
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
    fn transport_objects_keep_sha256_identities_and_deduplicate_shared_content()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = fixture(root.path())?;
        let prepared = PreparedImage::load(&path)?;
        let bytes = prepared.transfer_manifest()?;
        let id = content_id(&bytes);
        let objects = transfer_objects(&id, &bytes)?;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].digest.hex(), prepared.kernel.sha256());
        assert_eq!(objects[0].bytes, 20);
        assert!(transfer_objects(&"0".repeat(64), &bytes).is_err());
        Ok(())
    }

    #[test]
    fn capability_inspection_does_not_open_artifacts_but_full_loading_still_requires_them()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = fixture(root.path())?;
        let mut manifest: Manifest = serde_json::from_slice(&fs::read(&path)?)?;
        manifest.readiness_version = Some(cell_protocol::readiness::VERSION);
        manifest.volume_mount_version = Some(cell_protocol::volume::VERSION);
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        fs::remove_file(root.path().join("data"))?;
        let capabilities = runtime_capabilities(&path)?;
        assert!(capabilities.readiness && capabilities.volumes);
        assert!(matches!(
            PreparedImage::load(&path),
            Err(ImageError::Io { .. })
        ));
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn management_admission_reads_metadata_and_boot_still_rejects_corrupt_bytes()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = fixture(root.path())?;
        let image = PreparedImage::load(&path)?;
        let bytes = image.transfer_manifest()?;
        fs::write(&path, &bytes)?;
        fs::rename(
            root.path().join("data"),
            root.path().join(image.kernel.sha256()),
        )?;
        let runtime = management_runtime(root.path(), &bytes)?;
        assert_eq!(runtime.kernel.sha256, image.kernel.sha256());
        assert_eq!(runtime.kernel.size_bytes, image.kernel.size_bytes());
        runtime.kernel.verify()?;
        PreparedImage::load(&path)?;
        fs::write(&runtime.kernel.path, b"changed test fixture")?;
        management_runtime(root.path(), &bytes)?;
        assert!(runtime.kernel.verify().is_err());
        assert!(PreparedImage::load(&path).is_err());
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn management_metadata_refuses_artifact_symlinks_outside_its_cached_directory()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let path = fixture(root.path())?;
        let image = PreparedImage::load(&path)?;
        let bytes = image.transfer_manifest()?;
        fs::rename(root.path().join("data"), outside.path().join("data"))?;
        std::os::unix::fs::symlink(
            outside.path().join("data"),
            root.path().join(image.kernel.sha256()),
        )?;
        assert!(matches!(
            management_runtime(root.path(), &bytes),
            Err(ImageError::Invalid(_))
        ));
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn management_metadata_rejects_paths_outside_the_named_content_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = fixture(root.path())?;
        let image = PreparedImage::load(&path)?;
        fs::write(&path, image.transfer_manifest()?)?;
        let mut manifest = read_manifest(&path)?;
        manifest.kernel.path = "../data".into();
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        assert!(matches!(
            management_runtime(root.path(), &serde_json::to_vec(&manifest)?),
            Err(ImageError::Invalid(_))
        ));
        Ok(())
    }

    #[test]
    fn modified_artifact_is_rejected_before_use() -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = fixture(root.path())?;
        PreparedImage::load(&path)?;
        fs::write(root.path().join("data"), b"changed test fixture")?;
        assert!(
            matches!(PreparedImage::load(&path), Err(ImageError::Invalid(message)) if message.contains("checksum"))
        );
        Ok(())
    }

    #[test]
    fn path_traversal_is_rejected_even_for_an_existing_file()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let path = fixture(root.path())?;
        let mut manifest: Manifest = serde_json::from_slice(&fs::read(&path)?)?;
        manifest.kernel.path = "../data".into();
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        assert!(
            matches!(PreparedImage::load(&path), Err(ImageError::Invalid(message)) if message.contains("paths"))
        );
        Ok(())
    }
}
