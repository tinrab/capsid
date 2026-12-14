use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write as _},
    path::PathBuf,
    process::ExitCode,
};

use capsid_client::Client;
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
use clap::Subcommand;
use hyper::{
    StatusCode,
    header::{HeaderMap, HeaderValue, IF_MATCH, RANGE},
};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::{
    fs,
    io::{AsyncWrite, stdout},
    task,
};

use crate::{
    cli::{RequestArgs, TargetArgs, parse},
    output::{Output, Table},
};

// Reads standard input or writes standard output in place of a file.
const STANDARD: &str = "-";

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

    #[command(about = "Remove a bucket and every object in it")]
    Rm {
        bucket: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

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
            value_parser = parse::label,
            help = "User metadata as NAME=VALUE; repeat for several"
        )]
        metadata: Vec<(String, String)>,

        #[arg(long, help = "Only replace the object with this ETag")]
        if_match: Option<String>,

        #[arg(
            long,
            conflicts_with = "if_match",
            help = "Only write a key that has no object"
        )]
        if_absent: bool,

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
    Head {
        bucket: Selector,
        key: String,
    },

    #[command(about = "Write an object again under another key; no bytes move")]
    Cp {
        bucket: Selector,

        source: String,

        key: String,

        #[arg(long, help = "The bucket of the source, when it is another one")]
        from: Option<Name>,

        #[arg(long, help = "Only replace the object with this ETag")]
        if_match: Option<String>,

        #[arg(
            long,
            conflicts_with = "if_match",
            help = "Only write a key that has no object"
        )]
        if_absent: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Delete an object")]
    Delete {
        bucket: Selector,

        key: String,

        #[arg(long, help = "Only delete the object with this ETag")]
        if_match: Option<String>,
    },

    #[command(about = "List the objects of a bucket")]
    Objects {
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
            output.show(&bucket, |out| writeln!(out, "{}", bucket.name))?;
        }
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let found: Inspection = client.get(&route::bucket(&args.target)).await?;
            output.describe(&found)?;
        }
        Command::Rm { bucket, request } => {
            let request = RemoveRequest {
                request_id: request.announce("bucket removal", output),
            };
            let path = route::bucket_remove(&bucket);
            let bucket: Bucket = client.post(&path, &request).await?;
            output.show(&bucket, |out| writeln!(out, "{}", bucket.name))?;
        }
        Command::Put {
            bucket,
            key,
            file,
            content_type,
            metadata,
            if_match,
            if_absent,
            request,
        } => {
            let (source, digest, bytes) = task::spawn_blocking(move || source(file)).await??;
            let write = Write {
                key,
                digest,
                bytes,
                content_type: content_type.unwrap_or_else(|| DEFAULT_CONTENT_TYPE.to_owned()),
                metadata: metadata.into_iter().collect(),
                conditions: conditions(if_match.as_deref(), if_absent)?,
            };
            let request = request.announce("object write", output);
            let object = put(client, &bucket, source, write, request).await?;
            output.show(&object, |out| writeln!(out, "{}", object.etag()))?;
        }
        Command::Get {
            bucket,
            key,
            file,
            range,
            if_match,
        } => return get(client, &bucket, &key, file, range, if_match).await,
        Command::Head { bucket, key } => {
            let object: Object = client
                .get(&format!(
                    "{}?key={}",
                    route::bucket_head(&bucket),
                    encode(&key)
                ))
                .await?;
            output.describe(&object)?;
        }
        Command::Cp {
            bucket,
            source,
            key,
            from,
            if_match,
            if_absent,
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
                    conditions: conditions(if_match.as_deref(), if_absent)?,
                },
            };
            let object: Object = client.post(&route::bucket_copy(&bucket), &request).await?;
            output.show(&object, |out| writeln!(out, "{}", object.etag()))?;
        }
        Command::Delete {
            bucket,
            key,
            if_match,
        } => {
            let mut path = format!("{}?key={}", route::bucket_objects(&bucket), encode(&key));
            if let Some(expected) = if_match {
                path = format!("{path}&if_match={}", encode(&expected));
            }

            let deleted: Option<Object> = client.delete(&path).await?;
            output.show(&deleted, |out| match &deleted {
                Some(object) => writeln!(out, "{}", object.key),
                None => Ok(()),
            })?;
        }
        Command::Objects {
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
    Ok(ExitCode::SUCCESS)
}

fn encode(text: &str) -> String {
    utf8_percent_encode(text, NON_ALPHANUMERIC).to_string()
}

fn conditions(if_match: Option<&str>, if_absent: bool) -> Result<Conditions> {
    Ok(Conditions {
        if_match: if_match.map(parse_etag).transpose()?,
        if_none_match: if_absent.then_some(NoneMatch::Any),
    })
}

// The name of the bucket a selector names, for a copy within it.
async fn source_name(client: &Client, bucket: &Selector) -> Result<Name> {
    let found: Inspection = client.get(&route::bucket(bucket)).await?;
    found
        .bucket
        .map(|bucket| bucket.name)
        .ok_or_else(|| Error::not_found(format!("bucket {bucket} is not there")))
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

// Sends the pieces that its controller lacks, then writes the object.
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
    // The first, empty piece asks how much the controller holds.
    loop {
        let target = format!(
            "{blobs}?digest={}&bytes={bytes}&offset={offset}",
            write.digest
        );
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
        .put_bytes(
            &route::bucket_objects(bucket),
            serde_json::to_vec(&request)?,
        )
        .await?)
}

async fn get(
    client: &Client,
    bucket: &Selector,
    key: &str,
    file: PathBuf,
    range: Option<String>,
    if_match: Option<String>,
) -> Result<ExitCode> {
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

    let path = format!("{}?key={}", route::bucket_objects(bucket), encode(key));
    if file.as_os_str() == STANDARD {
        download(client, &path, headers, &mut stdout()).await?;
        return Ok(ExitCode::SUCCESS);
    }

    let partial = PathBuf::from(format!("{}.partial", file.display()));
    let mut sink = fs::File::create(&partial).await?;
    let result = download(client, &path, headers, &mut sink).await;
    drop(sink);
    match result {
        Ok(()) => fs::rename(&partial, &file).await?,
        Err(error) => {
            let _ = fs::remove_file(&partial).await;
            return Err(error);
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn download(
    client: &Client,
    path: &str,
    headers: HeaderMap,
    sink: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let (status, _) = client.download(path, headers, sink).await?;
    if status == StatusCode::NOT_MODIFIED {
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
        let mut path = format!(
            "{}?prefix={}",
            route::bucket_list(bucket),
            encode(&query.prefix)
        );
        if let Some(delimiter) = &query.delimiter {
            path = format!("{path}&delimiter={}", encode(delimiter));
        }

        if let Some(after) = &query.after {
            path = format!("{path}&after={}", encode(after));
        }

        if let Some(limit) = query.limit {
            path = format!("{path}&limit={limit}");
        }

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
