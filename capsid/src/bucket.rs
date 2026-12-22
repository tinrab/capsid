use std::{
    borrow::Cow,
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write as _},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_client::{Client, Query};
use capsid_error::{Error, Result};
use capsid_model::{
    Name, RequestId, Selector,
    api::route,
    bucket::{
        Bucket, Conditions, CopyObject, CopyRequest, CreateRequest, DEFAULT_CONTENT_TYPE,
        Inspection, ListQuery, Listing, NoneMatch, Object, PIECE_BYTES, PutRequest, RemoveRequest,
        Write, etag, parse_etag,
    },
};
use capsid_protocol::ContentDigest;
use clap::{Args, Subcommand};
use hyper::{
    StatusCode,
    header::{HeaderMap, HeaderValue, IF_MATCH, RANGE},
};
use serde::Serialize;
use tokio::{
    io::{AsyncWrite, stdout},
    task,
};

use crate::{
    cli::{ConfirmArgs, RequestArgs, TargetArgs, parse},
    download,
    output::{Output, Table},
};

// Reads standard input or writes standard output in place of a file.
const STANDARD: &str = "-";

#[derive(Args)]
pub(crate) struct ConditionArgs {
    #[arg(long, help = "Only replace the object with this ETag")]
    if_match: Option<String>,

    #[arg(
        long,
        conflicts_with = "if_match",
        help = "Only write a key that has no object"
    )]
    if_absent: bool,
}

impl ConditionArgs {
    fn conditions(self) -> Result<Conditions> {
        Ok(Conditions {
            if_match: self.if_match.as_deref().map(parse_etag).transpose()?,
            if_none_match: self.if_absent.then_some(NoneMatch::Any),
        })
    }
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a bucket for objects")]
    Create {
        name: Name,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    #[command(about = "Show a bucket with how many objects it holds")]
    Inspect(TargetArgs),

    #[command(about = "Remove a bucket and every object in it, which needs --yes")]
    Rm {
        target: Selector,

        #[command(flatten)]
        confirm: ConfirmArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(subcommand, about = "Work with the objects of a bucket")]
    Object(ObjectCommand),
}

#[derive(Subcommand)]
pub(crate) enum ObjectCommand {
    #[command(about = "Write a file, or standard input with -, as an object")]
    Put {
        bucket: Selector,

        key: String,

        #[arg(default_value = STANDARD)]
        file: PathBuf,

        #[arg(long)]
        content_type: Option<String>,

        #[arg(
            long = "meta",
            value_name = "NAME=VALUE",
            help = "User metadata; repeat for several"
        )]
        metadata: Vec<String>,

        #[command(flatten)]
        condition: ConditionArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Read an object into a file, or standard output with -")]
    Get {
        bucket: Selector,

        key: String,

        #[arg(default_value = STANDARD)]
        file: PathBuf,

        #[arg(
            long,
            help = "Bytes to read, as bytes=START-END, bytes=START-, or bytes=-N"
        )]
        range: Option<String>,

        #[arg(long, help = "Only read the object with this ETag")]
        if_match: Option<String>,
    },

    #[command(about = "Show an object without its bytes")]
    Inspect { bucket: Selector, key: String },

    #[command(about = "Write an object again under another key; no bytes move")]
    Cp {
        bucket: Selector,

        source: String,

        key: String,

        #[arg(long, help = "The bucket of the source, when it is another one")]
        from: Option<Name>,

        #[command(flatten)]
        condition: ConditionArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Remove an object")]
    Rm {
        bucket: Selector,

        key: String,

        #[arg(long, help = "Only remove the object with this ETag")]
        if_match: Option<String>,
    },

    #[command(about = "List the objects of a bucket")]
    Ls {
        bucket: Selector,

        #[arg(long, default_value = "")]
        prefix: String,

        #[arg(long, help = "Group keys up to this text after the prefix, such as /")]
        delimiter: Option<String>,

        #[arg(long, help = "List at most this many entries")]
        limit: Option<u32>,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create { name, request } => {
            let request = CreateRequest {
                request_id: request.announce("bucket creation", output),
                name,
            };
            let bucket: Bucket = client.post(route::BUCKETS, &request).await?;
            output.line(&bucket, &bucket.name)?;
        }
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let found: Inspection = client.get(&route::bucket(&args.target)).await?;
            output.describe(&found)?;
        }
        Command::Rm {
            target,
            confirm,
            request,
        } => {
            confirm.require("the bucket and every object in it")?;
            let request = RemoveRequest {
                request_id: request.announce("bucket removal", output),
            };
            let path = route::bucket_remove(&target);
            let bucket: Bucket = client.post(&path, &request).await?;
            output.line(&bucket, &bucket.name)?;
        }
        Command::Object(command) => run_object(command, client, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_object(command: ObjectCommand, client: &Client, output: Output) -> Result<()> {
    match command {
        ObjectCommand::Put {
            bucket,
            key,
            file,
            content_type,
            metadata,
            condition,
            request,
        } => {
            let (source, digest, bytes) = task::spawn_blocking(move || source(file)).await??;
            let write = Write {
                key,
                digest,
                bytes,
                content_type: content_type.unwrap_or_else(|| DEFAULT_CONTENT_TYPE.to_owned()),
                metadata: parse::variables("--meta", metadata)?,
                conditions: condition.conditions()?,
            };
            let request = request.announce("object write", output);
            let object = put(client, &bucket, source, write, request).await?;
            output.line(&object, object.etag())?;
        }
        ObjectCommand::Get {
            bucket,
            key,
            file,
            range,
            if_match,
        } => {
            let path = keyed(route::bucket_objects(&bucket), &key).into_path();
            get(client, &path, &file, headers(range, if_match)?, output).await?;
        }
        ObjectCommand::Inspect { bucket, key } => {
            let object: Object = client
                .get(&keyed(route::bucket_head(&bucket), &key).into_path())
                .await?;
            output.describe(&object)?;
        }
        ObjectCommand::Cp {
            bucket,
            source,
            key,
            from,
            condition,
            request,
        } => {
            let source_bucket = match from {
                Some(from) => from,
                None => source_name(client, &bucket).await?,
            };
            let request = CopyRequest {
                request_id: Some(request.announce("object copy", output)),
                copy: CopyObject {
                    source_bucket,
                    source_key: source,
                    key,
                    content_type: None,
                    metadata: None,
                    conditions: condition.conditions()?,
                },
            };
            let object: Object = client.post(&route::bucket_copy(&bucket), &request).await?;
            output.line(&object, object.etag())?;
        }
        ObjectCommand::Rm {
            bucket,
            key,
            if_match,
        } => {
            let query = keyed(route::bucket_objects(&bucket), &key).with_some("if_match", if_match);
            let deleted: Option<Object> = client.delete(&query.into_path()).await?;
            output.show(&deleted, |out| match &deleted {
                Some(object) => writeln!(out, "{}", object.key),
                None => Ok(()),
            })?;
        }
        ObjectCommand::Ls {
            bucket,
            prefix,
            delimiter,
            limit,
        } => {
            let query = ListQuery {
                prefix,
                delimiter,
                after: None,
                limit,
            };
            objects(client, &bucket, query, output).await?;
        }
    }
    Ok(())
}

fn keyed(path: String, key: &str) -> Query {
    Query::new(path).with("key", key)
}

// The name of the bucket a selector names, for a copy within it.
async fn source_name(client: &Client, bucket: &Selector) -> Result<Name> {
    let found: Inspection = client.get(&route::bucket(bucket)).await?;
    Ok(found.bucket.name)
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let buckets: Vec<Bucket> = client.get(route::BUCKETS).await?;
    let mut table = Table::listing(client, "NAME\tCREATED\tBUCKET").await?;
    for bucket in &buckets {
        table.project_row(
            bucket.project,
            format_args!("{}\t{}\t{}", bucket.name, bucket.created_at, bucket.id),
        );
    }

    output.table(&buckets, table)?;
    Ok(())
}

// A file to send, and its digest and size; standard input goes to a temporary
// file first, since the digest comes before the bytes.
fn source(file: PathBuf) -> Result<(File, ContentDigest, u64)> {
    let mut source = if file.as_os_str() == STANDARD {
        let mut spooled = tempfile::tempfile()?;
        io::copy(&mut io::stdin().lock(), &mut spooled)?;
        spooled
    } else {
        File::open(&file)?
    };
    source.rewind()?;
    let digest = ContentDigest::read(&mut source)?;
    let bytes = source.seek(SeekFrom::End(0))?;
    Ok((source, digest, bytes))
}

// Sends the pieces that the object's first holder lacks, then writes the object.
async fn put(
    client: &Client,
    bucket: &Selector,
    mut source: File,
    write: Write,
    request: RequestId,
) -> Result<Object> {
    let bytes = write.bytes;
    let blobs = route::bucket_blobs(bucket);
    let mut offset = 0;
    let mut piece = Vec::new();
    // The first, empty piece asks how much the first holder has.
    loop {
        let target = Query::new(blobs.as_str())
            .with("digest", write.digest)
            .with("bytes", bytes)
            .with("offset", offset)
            .into_path();
        let held: u64 = client.put_bytes(&target, piece).await?;
        if held >= bytes {
            break;
        }

        offset = held;
        source.seek(SeekFrom::Start(offset))?;
        piece = Vec::new();
        Read::by_ref(&mut source)
            .take(PIECE_BYTES)
            .read_to_end(&mut piece)?;
        if piece.is_empty() {
            return Err(Error::conflict("the file changed while it was sent"));
        }
    }

    let request = PutRequest {
        request_id: Some(request),
        write,
    };
    Ok(client
        .put_object(
            &route::bucket_objects(bucket),
            serde_json::to_vec(&request)?,
            bytes,
        )
        .await?)
}

fn headers(range: Option<String>, if_match: Option<String>) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    let header = |text: &str| {
        HeaderValue::from_str(text)
            .map_err(|error| Error::invalid("invalid header value").with_source(error))
    };
    if let Some(range) = range {
        headers.insert(RANGE, header(&range)?);
    }

    if let Some(expected) = if_match {
        headers.insert(IF_MATCH, header(&etag(&parse_etag(&expected)?))?);
    }
    Ok(headers)
}

#[derive(Serialize)]
struct Downloaded<'a> {
    path: Cow<'a, str>,

    bytes: u64,
}

async fn get(
    client: &Client,
    path: &str,
    file: &Path,
    headers: HeaderMap,
    output: Output,
) -> Result<()> {
    if file.as_os_str() == STANDARD {
        return read(client, path, headers, &mut stdout()).await;
    }

    download::into_file(file, async |sink| read(client, path, headers, sink).await).await?;
    let downloaded = Downloaded {
        path: file.to_string_lossy(),
        bytes: fs::metadata(file)?.len(),
    };
    output.line(&downloaded, &downloaded.path)?;
    Ok(())
}

async fn read(
    client: &Client,
    path: &str,
    headers: HeaderMap,
    sink: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    if client.download(path, headers, sink).await? == StatusCode::NOT_MODIFIED {
        return Err(Error::precondition_failed("the object was not read"));
    }
    Ok(())
}

async fn objects(
    client: &Client,
    bucket: &Selector,
    mut query: ListQuery,
    output: Output,
) -> Result<()> {
    let mut listing = Listing::default();
    loop {
        let path = Query::new(route::bucket_list(bucket))
            .with("prefix", &query.prefix)
            .with_some("delimiter", query.delimiter.as_ref())
            .with_some("after", query.after.as_ref())
            .with_some("limit", query.limit)
            .into_path();
        let page: Listing = client.get(&path).await?;
        listing.objects.extend(page.objects);
        listing.prefixes.extend(page.prefixes);
        match page.next {
            Some(next) if query.limit.is_none() => query.after = Some(next),
            next => {
                listing.next = next;
                break;
            }
        }
    }

    let mut table = Table::new("KEY\tBYTES\tWRITTEN\tETAG");
    for prefix in &listing.prefixes {
        table.row(format_args!("{prefix}\t-\t-\t-"));
    }

    for object in &listing.objects {
        table.row(format_args!(
            "{}\t{}\t{}\t{}",
            object.key,
            object.bytes,
            object.written_at,
            object.etag()
        ));
    }

    output.table(&listing, table)?;
    Ok(())
}
