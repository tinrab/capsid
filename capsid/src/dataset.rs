use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_client::{Client, Query};
use capsid_core::{Category, IgnoreNotFound, Scratch, len_u64};
use capsid_dataset::scan;
use capsid_error::{Error, Result};
use capsid_model::{
    Name, RequestId, Selector, Validate as _,
    api::route,
    dataset::{
        CHUNK_BYTES, CreateRequest, Dataset, Entry, Inspection, Manifest, Missing, PublishRequest,
        RemoveRequest, ShareRequest, Version,
    },
};
use capsid_protocol::{ContentDigest, HashingWriter};
use clap::{Subcommand, ValueEnum};
use serde::Serialize;
use tokio::task;

use crate::{
    cli::{ConfirmArgs, RequestArgs, TargetArgs},
    output::{Output, Table},
};

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum Audience {
    #[value(help = "The projects below")]
    Subtree,

    #[value(help = "Only its own project again")]
    None,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a dataset without any version")]
    Create {
        name: Name,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Publish a directory as the next version; a broken upload resumes")]
    Put {
        target: Selector,

        directory: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Download a version into a directory, skipping files it holds already")]
    Get {
        target: Selector,

        directory: PathBuf,

        #[arg(long, help = "The version to download; the newest by default")]
        version: Option<u32>,

        #[arg(
            long,
            help = "Remove what the directory holds that the version doesn't"
        )]
        delete: bool,
    },

    #[command(about = "List the datasets")]
    Ls,

    #[command(about = "Show a dataset with its versions")]
    Inspect(TargetArgs),

    #[command(about = "Let the projects below read a dataset, or no longer")]
    Share {
        target: Selector,

        #[arg(
            long,
            value_enum,
            help = "Who may read the dataset beside its own project"
        )]
        with: Audience,
    },

    #[command(about = "Remove a dataset, or one version of it, which needs --yes")]
    Rm {
        target: Selector,

        #[arg(long, help = "Remove only this version")]
        version: Option<u32>,

        #[command(flatten)]
        confirm: ConfirmArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create { name, request } => {
            let request = CreateRequest {
                request_id: request.announce("dataset creation", output),
                name,
            };
            let dataset: Dataset = client.post(route::DATASETS, &request).await?;
            output.line(&dataset, &dataset.name)?;
        }
        Command::Put {
            target,
            directory,
            request,
        } => put(client, &target, directory, request, output).await?,
        Command::Get {
            target,
            directory,
            version,
            delete,
        } => {
            let got = get(client, &target, &directory, version, delete).await?;
            output.line(
                &got,
                format_args!(
                    "{target}:{} into {}: {} files fetched, {} kept, {} removed",
                    got.version,
                    directory.display(),
                    got.fetched,
                    got.kept,
                    got.removed
                ),
            )?;
        }
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let found: Inspection = client.get(&route::dataset(&args.target)).await?;
            output.describe(&found)?;
        }
        Command::Share { target, with } => {
            let request = ShareRequest {
                shared: with == Audience::Subtree,
            };
            let path = route::dataset_share(&target);
            let dataset: Dataset = client.post(&path, &request).await?;
            output.line(&dataset, &dataset.name)?;
        }
        Command::Rm {
            target,
            version,
            confirm,
        } => {
            confirm.require(match version {
                Some(_) => "the version and the files that only it has",
                None => "the dataset with every version",
            })?;
            let path = route::dataset_remove(&target);
            let dataset: Dataset = client.post(&path, &RemoveRequest { version }).await?;
            output.line(&dataset, &dataset.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let datasets: Vec<Dataset> = client.get(route::DATASETS).await?;
    let mut table = Table::listing(client, "NAME\tNEWEST\tSHARED\tID").await?;
    for dataset in &datasets {
        table.project_row(
            dataset.project,
            format_args!(
                "{}\t{}\t{}\t{}",
                dataset.name,
                dataset.newest,
                if dataset.shared { "subtree" } else { "-" },
                dataset.id
            ),
        );
    }

    output.table(&datasets, table)?;
    Ok(())
}

// Sends only the files that the controller lacks, each from where an earlier
// upload stopped.
async fn put(
    client: &Client,
    dataset: &Selector,
    directory: PathBuf,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let scanned = task::spawn_blocking(move || scan(&directory, u64::MAX)).await??;
    let request_id = request.announce("dataset version", output);
    let version = publish(
        client,
        dataset,
        scanned.manifest,
        request_id,
        async |missing| {
            let path = scanned
                .sources
                .get(&missing.digest)
                .ok_or_else(|| Error::internal("the controller asks for an unknown file"))?;
            send_file(client, dataset, path, missing).await
        },
    )
    .await?;
    output.line(&version, format_args!("{dataset}:{}", version.number))?;
    Ok(())
}

// Creates the dataset `name` in the client's project unless it is there.
pub(crate) async fn ensure(client: &Client, name: &Selector) -> Result<()> {
    let datasets: Vec<Dataset> = client.get(route::DATASETS).await?;
    if datasets
        .iter()
        .any(|dataset| dataset.name.as_str() == name.as_str())
    {
        return Ok(());
    }

    let request = CreateRequest {
        request_id: RequestId::new(),
        name: name.as_str().parse()?,
    };
    match client.post::<_, Dataset>(route::DATASETS, &request).await {
        Ok(_) => Ok(()),
        Err(error) if error.category() == Category::Conflict => Ok(()),
        Err(error) => Err(error.into()),
    }
}

// Removes one version, whose files go too unless another version has them.
pub(crate) async fn remove_version(client: &Client, dataset: &Selector, number: u32) -> Result<()> {
    let request = RemoveRequest {
        version: Some(number),
    };
    let _: Dataset = client
        .post(&route::dataset_remove(dataset), &request)
        .await?;
    Ok(())
}

// Removes the versions before the newest `count`, except those that something
// mounts, if the dataset is there at all.
pub(crate) async fn keep_newest(client: &Client, dataset: &Selector, count: usize) -> Result<()> {
    let found: Inspection = match client.get(&route::dataset(dataset)).await {
        Err(error) if error.category() == Category::NotFound => return Ok(()),
        found => found?,
    };
    for version in found.versions.iter().skip(count) {
        match remove_version(client, dataset, version.number).await {
            Err(error) if !matches!(error.category(), Category::Conflict | Category::NotFound) => {
                return Err(error);
            }
            _ => {}
        }
    }
    Ok(())
}

// Publishes `manifest` as a new version once `send` sent each file the
// controller lacks.
pub(crate) async fn publish(
    client: &Client,
    dataset: &Selector,
    manifest: Manifest,
    request_id: RequestId,
    mut send: impl AsyncFnMut(Missing) -> Result<()>,
) -> Result<Version> {
    let missing: Vec<Missing> = client
        .post(&route::dataset_missing(dataset), &manifest)
        .await?;
    for file in missing {
        send(file).await?;
    }

    let request = PublishRequest {
        request_id,
        manifest,
    };
    Ok(client
        .post(&route::dataset_versions(dataset), &request)
        .await?)
}

// Sends a file the controller lacks, from where an earlier upload stopped.
pub(crate) async fn send_file(
    client: &Client,
    dataset: &Selector,
    path: &Path,
    mut file: Missing,
) -> Result<()> {
    let mut source = File::open(path)?;
    // An empty file still needs its one piece.
    loop {
        source.seek(SeekFrom::Start(file.offset))?;
        let mut piece = Vec::new();
        Read::by_ref(&mut source)
            .take(CHUNK_BYTES)
            .read_to_end(&mut piece)?;
        if piece.is_empty() && file.offset < file.bytes {
            return Err(Error::conflict(format!(
                "{} changed while it was sent",
                path.display()
            )));
        }

        let target = Query::new(route::dataset_files(dataset))
            .with("digest", &file.digest)
            .with("bytes", file.bytes)
            .with("offset", file.offset)
            .into_path();
        file.offset = client.put_bytes(&target, piece).await?;
        if file.offset >= file.bytes {
            break;
        }
    }
    Ok(())
}

#[derive(Serialize)]
pub(crate) struct Got {
    pub(crate) version: u32,

    pub(crate) fetched: u64,

    pub(crate) kept: u64,

    pub(crate) removed: u64,
}

// Downloads a version into `directory`. A file that is there with the same
// contents stays; a link in the way of a directory is replaced, so nothing is
// written outside `directory`.
pub(crate) async fn get(
    client: &Client,
    dataset: &Selector,
    directory: &Path,
    version: Option<u32>,
    delete: bool,
) -> Result<Got> {
    let (chosen, manifest) = read_version(client, dataset, version)
        .await?
        .ok_or_else(|| Error::not_found(format!("{dataset} has no version")))?;
    fs::create_dir_all(directory)?;
    let mut got = Got {
        version: chosen.number,
        fetched: 0,
        kept: 0,
        removed: 0,
    };
    for (name, entry) in &manifest.entries {
        let path = directory.join(name);
        match entry {
            Entry::Directory => match fs::symlink_metadata(&path).ignore_not_found()? {
                Some(metadata) if metadata.is_dir() => {}
                Some(_) => {
                    fs::remove_file(&path)?;
                    fs::create_dir(&path)?;
                }
                None => fs::create_dir(&path)?,
            },
            Entry::Link { target } => {
                if fs::read_link(&path).ok().as_deref() != Some(Path::new(target)) {
                    remove_any(&path)?;
                    symlink(target, &path)?;
                }
            }
            Entry::File {
                digest, executable, ..
            } => {
                if holds(&path, digest)? {
                    got.kept += 1;
                } else {
                    download(client, dataset, &chosen.manifest, digest, &path).await?;
                    got.fetched += 1;
                }

                let mode = if *executable { 0o755 } else { 0o644 };
                fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
            }
        }
    }

    if delete {
        got.removed = remove_unlisted(directory, "", &manifest)?;
    }
    Ok(got)
}

// The files of version `number`.
pub(crate) async fn manifest(client: &Client, dataset: &Selector, number: u32) -> Result<Manifest> {
    let (_, manifest) = read_version(client, dataset, Some(number))
        .await?
        .ok_or_else(|| Error::not_found(format!("{dataset} has no version {number}")))?;
    Ok(manifest)
}

// The files of the newest version, if the dataset has one.
pub(crate) async fn newest_manifest(
    client: &Client,
    dataset: &Selector,
) -> Result<Option<Manifest>> {
    Ok(read_version(client, dataset, None)
        .await?
        .map(|(_, manifest)| manifest))
}

// Version `number` of `dataset`, or its newest without one, with its checked
// files; none when the dataset has no version at all.
async fn read_version(
    client: &Client,
    dataset: &Selector,
    number: Option<u32>,
) -> Result<Option<(Version, Manifest)>> {
    let found: Inspection = client.get(&route::dataset(dataset)).await?;
    let version = match number {
        Some(number) => Some(
            found
                .versions
                .into_iter()
                .find(|version| version.number == number)
                .ok_or_else(|| Error::not_found(format!("{dataset} has no version {number}")))?,
        ),
        None => found.versions.into_iter().next(),
    };
    let Some(version) = version else {
        return Ok(None);
    };
    let manifest = Manifest::decode(&read_manifest(client, dataset, &version.manifest).await?)?;
    manifest.validate()?;
    Ok(Some((version, manifest)))
}

fn piece_path(
    dataset: &Selector,
    manifest: &ContentDigest,
    file: Option<&ContentDigest>,
    offset: u64,
) -> String {
    Query::new(route::dataset_files(dataset))
        .with("manifest", manifest)
        .with("offset", offset)
        .with_some("file", file)
        .into_path()
}

async fn read_manifest(
    client: &Client,
    dataset: &Selector,
    manifest: &ContentDigest,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        let piece = client
            .get_bytes(&piece_path(dataset, manifest, None, len_u64(bytes.len())))
            .await?;
        if piece.is_empty() {
            return Ok(bytes);
        }

        bytes.extend_from_slice(&piece);
    }
}

// Writes a file beside where it goes and moves it there once its contents
// match their digest.
async fn download(
    client: &Client,
    dataset: &Selector,
    manifest: &ContentDigest,
    digest: &ContentDigest,
    path: &Path,
) -> Result<()> {
    let staging = Scratch::new(path.with_file_name(format!(".{}.capsid-part", digest.hex())));
    let mut writer = HashingWriter::new(File::create(staging.path())?);
    loop {
        let offset = writer.length();
        let piece = client
            .get_bytes(&piece_path(dataset, manifest, Some(digest), offset))
            .await?;
        if piece.is_empty() {
            break;
        }

        writer.write_all(&piece)?;
    }

    if writer.digest() != *digest {
        return Err(Error::corrupt(format!(
            "{} differs from its digest",
            path.display()
        )));
    }

    writer.into_inner().sync_all()?;
    remove_any(path)?;
    staging.persist(path)?;
    Ok(())
}

fn holds(path: &Path, digest: &ContentDigest) -> Result<bool> {
    match fs::symlink_metadata(path).ignore_not_found()? {
        Some(metadata) if metadata.is_file() => {
            Ok(ContentDigest::read(File::open(path)?)? == *digest)
        }
        _ => Ok(false),
    }
}

fn remove_any(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path).ignore_not_found()? {
        Some(metadata) if metadata.is_dir() => fs::remove_dir_all(path)?,
        Some(_) => fs::remove_file(path)?,
        None => {}
    }
    Ok(())
}

fn remove_unlisted(directory: &Path, prefix: &str, manifest: &Manifest) -> Result<u64> {
    let mut removed = 0;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = format!("{prefix}{}", entry.file_name().to_string_lossy());
        match manifest.entries.get(&name) {
            None => {
                remove_any(&entry.path())?;
                removed += 1;
            }
            Some(Entry::Directory) => {
                removed += remove_unlisted(&entry.path(), &format!("{name}/"), manifest)?;
            }
            Some(_) => {}
        }
    }
    Ok(removed)
}
