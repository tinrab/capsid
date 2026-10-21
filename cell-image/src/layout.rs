use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read},
    path::Path,
};

use cell_oci_spec::image::{Descriptor, ImageConfiguration, ImageIndex, ImageManifest};
use flate2::read::MultiGzDecoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{ContentDigest, platform};

/// Invalid, unsupported, or incomplete OCI content.
#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    /// A filesystem or streaming operation failed.
    #[error("image I/O: {0}")]
    Io(#[from] io::Error),
    /// A JSON document did not match the OCI schema.
    #[error("image JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// OCI decoding or intrinsic document validation failed.
    #[error("image document: {0}")]
    Spec(#[from] cell_oci_spec::Error),
    /// An image fails the supported-image contract.
    #[error("invalid OCI image: {0}")]
    Invalid(String),
    /// The selected image cannot run on the supported backend.
    #[error("unsupported image platform: {0}")]
    UnsupportedPlatform(String),
}

pub(crate) fn invalid(reason: impl Into<String>) -> ImageError {
    ImageError::Invalid(reason.into())
}

/// Archive readers use generic I/O errors for malformed encodings. Keep actual
/// operating-system and resource errors distinct from those parser diagnostics.
pub(crate) fn input_error(error: io::Error) -> ImageError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(current) = cause {
        if let Some(io) = current.downcast_ref::<io::Error>()
            && (io.raw_os_error().is_some()
                || matches!(
                    io.kind(),
                    io::ErrorKind::StorageFull
                        | io::ErrorKind::OutOfMemory
                        | io::ErrorKind::TimedOut
                ))
        {
            return ImageError::Io(error);
        }
        cause = current.source();
    }
    invalid(format!("invalid archive stream: {error}"))
}

/// Preparation limits shared by validation and the isolated builder.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageLimits {
    /// Maximum total bytes in the source archive and referenced compressed layers.
    pub source_bytes: u64,
    /// Maximum total uncompressed layer bytes and declared entry sizes.
    pub expanded_bytes: u64,
    /// Maximum number of transport entries, layer entries, and materialized files.
    pub files: u64,
    /// Maximum layers per image.
    pub layers: usize,
}

impl Default for ImageLimits {
    fn default() -> Self {
        Self {
            source_bytes: 512 * 1024 * 1024,
            expanded_bytes: 1024 * 1024 * 1024,
            files: 100_000,
            layers: 128,
        }
    }
}

/// Image process defaults, separate from an instance's resolved overrides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageDefaults {
    /// Default executable and fixed arguments.
    pub entrypoint: Vec<String>,
    /// Default arguments, or executable when no entrypoint exists.
    pub command: Vec<String>,
    /// Image environment. Repeated keys use the last value.
    pub environment: BTreeMap<String, String>,
    /// Absolute application working directory.
    pub working_directory: String,
    /// Guest user, optionally followed by a group.
    pub user: String,
    /// Initial application termination signal.
    pub stop_signal: String,
}

impl ImageDefaults {
    /// Resolve command replacement and a single-executable entrypoint override.
    /// An explicit entrypoint clears the image command, including when empty.
    pub fn resolve_argv(&self, command: &[String], entrypoint: Option<&str>) -> Vec<String> {
        match entrypoint {
            Some(value) => {
                let mut result = if value.is_empty() {
                    Vec::new()
                } else {
                    vec![value.to_owned()]
                };
                result.extend_from_slice(command);
                result
            }
            None => self
                .entrypoint
                .iter()
                .chain(if command.is_empty() {
                    self.command.as_slice()
                } else {
                    command
                })
                .cloned()
                .collect(),
        }
    }

    /// Combine image entrypoint and command without invoking a shell.
    pub fn argv(&self) -> Vec<String> {
        self.entrypoint
            .iter()
            .chain(&self.command)
            .cloned()
            .collect()
    }

    fn from_configuration(configuration: &ImageConfiguration) -> Result<Self, ImageError> {
        let config = configuration.config.clone().unwrap_or_default();
        let mut environment = BTreeMap::new();
        for assignment in config.env.iter().flatten() {
            let (key, value) = assignment
                .split_once('=')
                .ok_or_else(|| invalid("environment entry has no '='"))?;
            if key.is_empty() || key.len() > 128 || assignment.contains('\0') || value.len() > 4096
            {
                return Err(invalid("invalid environment assignment"));
            }
            environment.insert(key.to_owned(), value.to_owned());
        }
        let result = Self {
            entrypoint: config.entrypoint.clone().unwrap_or_default(),
            command: config.cmd.clone().unwrap_or_default(),
            environment,
            working_directory: config
                .working_dir
                .as_deref()
                .filter(|v| !v.is_empty())
                .unwrap_or("/")
                .to_owned(),
            user: config
                .user
                .as_deref()
                .filter(|v| !v.is_empty())
                .unwrap_or("0")
                .to_owned(),
            stop_signal: config
                .stop_signal
                .as_deref()
                .filter(|v| !v.is_empty())
                .unwrap_or("SIGTERM")
                .to_owned(),
        };
        if result.entrypoint.len() + result.command.len() > 128
            || result
                .entrypoint
                .iter()
                .chain(&result.command)
                .any(|v| v.len() > 4096 || v.contains('\0'))
            || result.environment.len() > 128
            || !result.working_directory.starts_with('/')
            || result.working_directory.contains('\0')
            || result.user.contains('\0')
            || result.user.len() > 256
            || result.stop_signal.contains('\0')
            || result.stop_signal.len() > 32
            || serde_json::to_vec(&result)?.len() > 32 * 1024
        {
            return Err(invalid("image process defaults exceed supported limits"));
        }
        Ok(result)
    }
}

/// One complete, checksum-verified Linux amd64 image in a private OCI layout.
#[derive(Debug)]
pub struct VerifiedImage {
    /// Selected immutable manifest identity.
    pub manifest: ContentDigest,
    /// Preserved image process defaults.
    pub defaults: ImageDefaults,
    descriptor: Descriptor,
}

impl VerifiedImage {
    /// Select and validate an image. This does not extract filesystem layers.
    pub fn load(
        root: &Path,
        reference: Option<&str>,
        limits: &ImageLimits,
    ) -> Result<Self, ImageError> {
        let root = fs::canonicalize(root)?;
        let _: cell_oci_spec::image::OciLayout = read_json(&root, &root.join("oci-layout"))?;
        let index: ImageIndex = read_json(&root, &root.join("index.json"))?;
        if index.schema_version != 2 || index.manifests.len() > 128 {
            return Err(invalid("unsupported image index"));
        }
        let mut candidates = Vec::new();
        let mut remaining = 128;
        let mut selected = false;
        for descriptor in &index.manifests {
            if reference.is_some_and(|reference| {
                descriptor
                    .annotations
                    .as_ref()
                    .and_then(|a| a.get("org.opencontainers.image.ref.name"))
                    .map(String::as_str)
                    != Some(reference)
            }) {
                continue;
            }
            selected = true;
            collect(&root, descriptor, 0, &mut remaining, &mut candidates)?;
        }
        let descriptor = match candidates.as_slice() {
            [descriptor] => descriptor.clone(),
            [] if !selected => return Err(invalid("no matching image reference")),
            [] => {
                return Err(ImageError::UnsupportedPlatform(
                    "no matching Linux amd64 image".to_owned(),
                ));
            }
            _ => {
                return Err(invalid(
                    "ambiguous image selection; specify one image reference",
                ));
            }
        };
        let manifest: ImageManifest = read_blob_json(&root, &descriptor)?;
        if manifest.schema_version != 2 || manifest.layers.len() > limits.layers {
            return Err(invalid("unsupported manifest version or too many layers"));
        }
        if !matches!(
            manifest.config.media_type.as_ref(),
            "application/vnd.oci.image.config.v1+json"
                | "application/vnd.docker.container.image.v1+json"
        ) {
            return Err(invalid("unsupported image configuration media type"));
        }
        let config: ImageConfiguration = read_blob_json(&root, &manifest.config)?;
        if !platform::configuration_matches(&config) {
            return Err(ImageError::UnsupportedPlatform(
                "requires Linux amd64 without additional OS features".to_owned(),
            ));
        }
        if config.rootfs.kind != "layers" || config.rootfs.diff_ids.len() != manifest.layers.len() {
            return Err(invalid(
                "unsupported rootfs type or inconsistent layer count",
            ));
        }
        let (mut source, mut expanded, mut files) = (0u64, 0u64, 0u64);
        for (layer, diff_id) in manifest.layers.iter().zip(&config.rootfs.diff_ids) {
            source = source
                .checked_add(layer.size.get())
                .ok_or_else(|| invalid("layer size overflow"))?;
            if source > limits.source_bytes {
                return Err(invalid("source layer byte limit exceeded"));
            }
            let file = verified_blob(&root, layer, limits.source_bytes)?;
            let decoder: Box<dyn Read> = match layer.media_type.as_ref() {
                "application/vnd.oci.image.layer.v1.tar" => Box::new(file),
                "application/vnd.oci.image.layer.v1.tar+gzip"
                | "application/vnd.docker.image.rootfs.diff.tar.gzip" => {
                    Box::new(MultiGzDecoder::new(file))
                }
                _ => {
                    return Err(invalid(
                        "unsupported layer media type; supported encodings are tar and gzip",
                    ));
                }
            };
            verify_layer(decoder, diff_id.as_str(), limits, &mut expanded, &mut files)?;
        }
        Ok(Self {
            manifest: descriptor.digest.to_string().parse().map_err(invalid)?,
            defaults: ImageDefaults::from_configuration(&config)?,
            descriptor,
        })
    }

    /// Give the verified selection a private stable tag understood by umoci.
    pub fn select_for_unpack(&self, root: &Path) -> Result<(), ImageError> {
        let mut descriptor = self.descriptor.clone();
        if descriptor.media_type.as_ref() == "application/vnd.docker.distribution.manifest.v2+json"
        {
            // umoci consumes OCI manifests. Adapt only verified descriptor media
            // types in the private builder layout; source identity stays intact.
            let mut manifest: ImageManifest = read_blob_json(root, &descriptor)?;
            manifest.media_type = Some("application/vnd.oci.image.manifest.v1+json".into());
            let mut config = manifest.config.clone();
            config.media_type = "application/vnd.oci.image.config.v1+json".into();
            manifest.config = config;
            for layer in &mut manifest.layers {
                if layer.media_type.as_ref() == "application/vnd.docker.image.rootfs.diff.tar.gzip"
                {
                    layer.media_type = "application/vnd.oci.image.layer.v1.tar+gzip".into();
                }
            }
            let bytes = serde_json::to_vec(&manifest)?;
            let digest = ContentDigest::read(bytes.as_slice())?;
            fs::write(root.join("blobs/sha256").join(digest.hex()), &bytes)?;
            descriptor = serde_json::from_value(serde_json::json!({
                "mediaType":"application/vnd.oci.image.manifest.v1+json",
                "digest":digest,"size":bytes.len()
            }))?;
        }
        descriptor.annotations = Some(std::collections::BTreeMap::from([(
            "org.opencontainers.image.ref.name".to_owned(),
            "cell".to_owned(),
        )]));
        fs::write(
            root.join("index.json"),
            serde_json::to_vec(&serde_json::json!({"schemaVersion":2,"manifests":[descriptor]}))?,
        )?;
        Ok(())
    }
}

fn collect(
    root: &Path,
    descriptor: &Descriptor,
    depth: usize,
    remaining: &mut usize,
    candidates: &mut Vec<Descriptor>,
) -> Result<(), ImageError> {
    if depth > 4 || *remaining == 0 {
        return Err(invalid("image index nesting or descriptor limit exceeded"));
    }
    *remaining -= 1;
    if !platform::descriptor_matches(descriptor) {
        return Ok(());
    }
    match descriptor.media_type.as_ref() {
        "application/vnd.oci.image.index.v1+json"
        | "application/vnd.docker.distribution.manifest.list.v2+json" => {
            let index: ImageIndex = read_blob_json(root, descriptor)?;
            if index.schema_version != 2 || index.manifests.len() > 128 {
                return Err(invalid("invalid nested image index"));
            }
            for child in &index.manifests {
                collect(root, child, depth + 1, remaining, candidates)?;
            }
        }
        "application/vnd.oci.image.manifest.v1+json"
        | "application/vnd.docker.distribution.manifest.v2+json" => {
            let manifest: ImageManifest = read_blob_json(root, descriptor)?;
            let config: ImageConfiguration = read_blob_json(root, &manifest.config)?;
            if platform::configuration_matches(&config) {
                candidates.push(descriptor.clone());
            }
        }
        _ => {
            return Err(invalid(
                "descriptor is not a supported container image or index",
            ));
        }
    }
    Ok(())
}

fn open_regular(root: &Path, path: &Path) -> Result<File, ImageError> {
    let canonical = fs::canonicalize(path)?;
    if !canonical.starts_with(root) || !fs::symlink_metadata(path)?.is_file() {
        return Err(invalid(
            "layout entries must be regular files within the OCI layout",
        ));
    }
    Ok(File::open(canonical)?)
}

fn read_json<T: serde::de::DeserializeOwned + cell_oci_spec::Validate>(
    root: &Path,
    path: &Path,
) -> Result<T, ImageError> {
    let mut bytes = Vec::new();
    open_regular(root, path)?
        .take(1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 1024 * 1024 {
        return Err(invalid("OCI JSON document exceeds 1 MiB"));
    }
    Ok(cell_oci_spec::json::from_slice(&bytes)?)
}

fn verified_blob(root: &Path, descriptor: &Descriptor, limit: u64) -> Result<File, ImageError> {
    let digest: ContentDigest = descriptor.digest.to_string().parse().map_err(invalid)?;
    if descriptor.size.get() > limit {
        return Err(invalid("OCI descriptor exceeds byte limit"));
    }
    let path = root.join("blobs/sha256").join(digest.hex());
    let mut file = open_regular(root, &path)?;
    if file.metadata()?.len() != descriptor.size.get() || ContentDigest::read(&mut file)? != digest
    {
        return Err(invalid(format!("blob size or digest mismatch: {digest}")));
    }
    use std::io::Seek;
    file.rewind()?;
    Ok(file)
}

fn read_blob_json<T: serde::de::DeserializeOwned + cell_oci_spec::Validate>(
    root: &Path,
    descriptor: &Descriptor,
) -> Result<T, ImageError> {
    let mut file = verified_blob(root, descriptor, 1024 * 1024)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(cell_oci_spec::json::from_slice(&bytes)?)
}

struct Hashed<R> {
    inner: R,
    digest: Sha256,
    bytes: u64,
}
impl<R: Read> Read for Hashed<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.inner.read(buffer)?;
        self.digest.update(&buffer[..count]);
        self.bytes += count as u64;
        Ok(count)
    }
}

fn verify_layer(
    source: impl Read,
    expected: &str,
    limits: &ImageLimits,
    expanded: &mut u64,
    files: &mut u64,
) -> Result<(), ImageError> {
    let expected: ContentDigest = expected.parse().map_err(invalid)?;
    let available = limits.expanded_bytes.saturating_sub(*expanded);
    let mut source = Hashed {
        inner: source.take(available.saturating_add(1)),
        digest: Sha256::new(),
        bytes: 0,
    };
    let mut declared = 0u64;
    {
        let mut archive = tar::Archive::new(&mut source);
        archive.set_max_metadata_size(crate::metadata::MAX_HEADER_BYTES);
        for entry in archive.entries().map_err(input_error)? {
            let mut entry = entry.map_err(input_error)?;
            crate::metadata::validate(&mut entry)?;
            *files += 1;
            declared = declared
                .checked_add(entry.size())
                .ok_or_else(|| invalid("layer entry size overflow"))?;
            if *files > limits.files || declared > available {
                return Err(invalid("layer file count or expanded size limit exceeded"));
            }
        }
    }
    io::copy(&mut source, &mut io::sink()).map_err(input_error)?;
    if source.bytes > available {
        return Err(invalid("expanded layer byte limit exceeded"));
    }
    *expanded += source.bytes;
    if format!("{:x}", source.digest.finalize()) != expected.hex() {
        return Err(invalid("uncompressed layer DiffID mismatch"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "metadata_tests.rs"]
mod metadata_tests;
