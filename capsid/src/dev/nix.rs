use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Write as _},
    path::{Path, PathBuf},
    slice,
};

use capsid_client::Client;
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId, Runtime, Selector,
    api::{NixLayerRequest, NixPath, route},
    dataset::{Dataset, Entry, Manifest, ShareRequest},
    dev::{Cache, LockedNix, LockedPath},
    image::Preparation,
};
use capsid_nix::{NarInfo, PublicKey, StorePath, decompress, format_sha256, parse_sha256};
use capsid_protocol::{ContentDigest, HashingReader, HashingWriter};
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::task;

use crate::{
    dataset::{newest_manifest, publish, send_file},
    dev::snapshot::ensure_dataset,
    image::{PREPARATION_TIMEOUT, wait_preparation},
    output::Output,
};

// The cache every file trusts after its own.
const DEFAULT_CACHE: &str = "https://cache.nixos.org";

const DEFAULT_KEY: &str = "cache.nixos.org-1:6NCHdD59X431o0gWypbMrAURkbJ16ZPMQFGspcDShjY=";

// The dataset that keeps the compressed archives of store paths, in the
// project environments are built in.
const STORE_DATASET: &str = "nix-store";

const MAX_CLOSURE: usize = 16 * 1024;

// How many `.narinfo` files are fetched at once.
const FETCHES: usize = 16;

// The directory of the store dataset that holds the archives.
const ARCHIVES: &str = "nar";

const USER_AGENT: &str = concat!("capsid/", env!("CARGO_PKG_VERSION"));

struct Trusted {
    url: String,

    key: PublicKey,
}

// The store dataset's version that holds a closure's archives, and the file
// of each store path's archive in it.
pub(crate) struct Stored {
    manifest: ContentDigest,

    files: BTreeMap<String, ContentDigest>,
}

struct Archive {
    digest: ContentDigest,

    bytes: u64,

    // Where it was fetched to, when the dataset's newest version lacked it.
    staged: Option<PathBuf>,
}

pub(crate) struct LayerRequest<'a> {
    pub(crate) base: &'a str,

    pub(crate) image: &'a str,

    pub(crate) runtime: Runtime,

    pub(crate) nix: &'a LockedNix,

    pub(crate) stored: &'a Stored,
}

// The caches in the order they are asked: the file's, then the default.
fn trusted(caches: &[Cache]) -> Result<Vec<Trusted>> {
    caches
        .iter()
        .map(|cache| (cache.url.as_str(), cache.key.as_str()))
        .chain([(DEFAULT_CACHE, DEFAULT_KEY)])
        .map(|(url, key)| {
            Ok(Trusted {
                url: url.trim_end_matches('/').to_owned(),
                key: PublicKey::parse(key)?,
            })
        })
        .collect()
}

fn http() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .build()
        .map_err(|error| Error::internal("the HTTP client failed to start").with_source(error))
}

// The closure of `roots` as the caches describe it: every path they reach
// through `References`, each from the first cache that has it signed by that
// cache's key, sorted by path.
pub(crate) async fn closure(caches: &[Cache], roots: &[String]) -> Result<Vec<LockedPath>> {
    let trusted = trusted(caches)?;
    let http = http()?;
    let mut found: BTreeMap<StorePath, LockedPath> = BTreeMap::new();
    let mut queued: BTreeSet<StorePath> = BTreeSet::new();
    let mut waiting: Vec<StorePath> = Vec::new();
    for root in roots {
        let path = StorePath::parse(root)?;
        if queued.insert(path.clone()) {
            waiting.push(path);
        }
    }

    let mut running = FuturesUnordered::new();
    loop {
        while running.len() < FETCHES
            && let Some(path) = waiting.pop()
        {
            running.push(describe(&http, &trusted, path));
        }

        let Some(described) = running.next().await else {
            break;
        };
        let (info, cache) = described?;
        for reference in &info.references {
            if queued.insert(reference.clone()) {
                if queued.len() > MAX_CLOSURE {
                    return Err(Error::quota_exceeded(format!(
                        "the packages' closure has more than {MAX_CLOSURE} store paths"
                    )));
                }

                waiting.push(reference.clone());
            }
        }

        let mut references: Vec<String> = info
            .references
            .iter()
            .filter(|reference| **reference != info.store_path)
            .map(ToString::to_string)
            .collect();
        references.sort();
        found.insert(
            info.store_path.clone(),
            LockedPath {
                path: info.store_path.to_string(),
                nar_hash: format_sha256(&info.nar_hash),
                nar_size: info.nar_size,
                references,
                cache,
                url: info.url,
                compression: info.compression,
            },
        );
    }
    Ok(found.into_values().collect())
}

// The `.narinfo` of `path` from the first cache that has one, checked against
// that cache's key.
async fn describe(
    http: &reqwest::Client,
    trusted: &[Trusted],
    path: StorePath,
) -> Result<(NarInfo, String)> {
    for cache in trusted {
        let url = format!("{}/{}.narinfo", cache.url, path.digest());
        let response = http
            .get(&url)
            .send()
            .await
            .map_err(|error| fetch_error(&url, error))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            continue;
        }

        let text = response
            .error_for_status()
            .map_err(|error| fetch_error(&url, error))?
            .text()
            .await
            .map_err(|error| fetch_error(&url, error))?;
        let info = NarInfo::parse(&text)?;
        if info.store_path != path {
            return Err(Error::invalid(format!(
                "{url} describes {}",
                info.store_path
            )));
        }

        info.verify(slice::from_ref(&cache.key))?;
        if !matches!(info.compression.as_str(), "xz" | "zstd" | "none") {
            return Err(Error::unsupported(format!(
                "{path} is compressed with {}; Capsid reads xz, zstd, and none",
                info.compression
            )));
        }
        return Ok((info, cache.url.clone()));
    }

    Err(Error::not_found(format!(
        "no cache has {path}; Capsid builds no Nix derivations, so every package must be in a cache"
    )))
}

fn fetch_error(url: &str, error: reqwest::Error) -> Error {
    Error::busy(format!("fetching {url}")).with_source(error)
}

// Publishes the closure's archives as a version of the store dataset,
// fetching from the caches only the archives its newest version lacks.
pub(crate) async fn store(client: &Client, nix: &LockedNix, output: Output) -> Result<Stored> {
    let dataset: Selector = STORE_DATASET.parse()?;
    ensure_dataset(client, &dataset).await?;
    // The archives are shared with the projects below, which check every one
    // against their own lock.
    let _: Dataset = client
        .post(
            &route::dataset_share(&dataset),
            &ShareRequest { shared: true },
        )
        .await?;
    let newest = newest_manifest(client, &dataset).await?.unwrap_or_default();
    let http = http()?;
    let staging = tempfile::tempdir()?;
    let mut manifest = Manifest::default();
    manifest
        .entries
        .insert(ARCHIVES.to_owned(), Entry::Directory);
    let mut archives: BTreeMap<String, Archive> = BTreeMap::new();
    for path in &nix.paths {
        let name = archive_name(path)?;
        let archive = if let Some(Entry::File { digest, bytes, .. }) = newest.entries.get(&name) {
            Archive {
                digest: digest.clone(),
                bytes: *bytes,
                staged: None,
            }
        } else {
            output.progress(format_args!("nix: fetching {}", path.path));
            let file = staging.path().join(archives.len().to_string());
            let (digest, bytes) = download(&http, path, &file).await?;
            Archive {
                digest,
                bytes,
                staged: Some(file),
            }
        };
        manifest.entries.insert(
            name,
            Entry::File {
                digest: archive.digest.clone(),
                bytes: archive.bytes,
                executable: false,
            },
        );
        archives.insert(path.path.clone(), archive);
    }

    let version = publish(
        client,
        &dataset,
        manifest,
        RequestId::new(),
        async |missing| {
            // An archive the newest version lists is one the controller has.
            let file = archives
                .values()
                .find(|archive| archive.digest == missing.digest)
                .and_then(|archive| archive.staged.as_ref())
                .ok_or_else(|| {
                    Error::internal("the controller lacks an archive the store dataset lists")
                })?;
            send_file(client, &dataset, file, missing).await
        },
    )
    .await?;
    Ok(Stored {
        manifest: version.manifest,
        files: archives
            .into_iter()
            .map(|(path, archive)| (path, archive.digest))
            .collect(),
    })
}

// An archive is named by its NAR's hash, since a cache may compress the same
// NAR again into other bytes.
fn archive_name(path: &LockedPath) -> Result<String> {
    Ok(format!(
        "{ARCHIVES}/{}.{}",
        parse_sha256(&path.nar_hash)?.hex(),
        path.compression
    ))
}

// Fetches a compressed archive and checks that it decompresses to the NAR its
// signed `.narinfo` describes; the `FileHash` there is not signed, and caches
// serve archives that differ from it. Returns the archive's digest and size.
async fn download(
    http: &reqwest::Client,
    path: &LockedPath,
    file: &Path,
) -> Result<(ContentDigest, u64)> {
    let url = format!("{}/{}", path.cache, path.url);
    let mut response = http
        .get(&url)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|error| fetch_error(&url, error))?;
    // No compression makes an archive much larger than its NAR.
    let limit = path.nar_size + path.nar_size / 8 + MIB;
    let mut writer = HashingWriter::new(File::create(file)?);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| fetch_error(&url, error))?
    {
        writer.write_all(&chunk)?;
        if writer.length() > limit {
            return Err(Error::corrupt(format!(
                "{url} is larger than its NAR could compress to"
            )));
        }
    }

    let archive = (writer.digest(), writer.length());
    let nar = (parse_sha256(&path.nar_hash)?, path.nar_size);
    let source = file.to_owned();
    let compression = path.compression.clone();
    let found = task::spawn_blocking(move || -> Result<(ContentDigest, u64)> {
        let mut reader = HashingReader::new(decompress(&compression, File::open(source)?)?);
        io::copy(&mut reader, &mut io::sink())?;
        Ok((reader.digest(), reader.length()))
    })
    .await??;
    if found != nar {
        return Err(Error::corrupt(format!(
            "{url} differs from the NarHash and NarSize its signed .narinfo gives"
        )));
    }
    Ok(archive)
}

// The layer of the closure over `base`, made by the controller from the store
// dataset's version and named `image`.
pub(crate) async fn layer(
    client: &Client,
    request: LayerRequest<'_>,
    output: Output,
) -> Result<()> {
    let paths = request
        .nix
        .paths
        .iter()
        .map(|path| {
            Ok(NixPath {
                path: path.path.clone(),
                file: request
                    .stored
                    .files
                    .get(&path.path)
                    .cloned()
                    .ok_or_else(|| Error::internal("a locked path has no archive"))?,
                compression: path.compression.clone(),
                nar_hash: parse_sha256(&path.nar_hash)?,
                nar_size: path.nar_size,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let body = NixLayerRequest {
        request_id: RequestId::new(),
        base: request.base.to_owned(),
        name: request.image.to_owned(),
        runtime: request.runtime,
        dataset: STORE_DATASET.parse()?,
        manifest: request.stored.manifest.clone(),
        paths,
    };
    let preparation: Preparation = client.post(route::NIX_LAYERS, &body).await?;
    wait_preparation(client, preparation, PREPARATION_TIMEOUT, output).await?;
    Ok(())
}
