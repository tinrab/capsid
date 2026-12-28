use std::{io, sync::Arc, time::Duration};

use axum::{
    Extension, Json,
    body::Body,
    extract::{ConnectInfo, Path},
    http::header,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_core::{OCTET_STREAM, len_u64, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::with_deadline;
use capsid_model::{
    RequestId, Valid,
    access::ObjectKind,
    api::route,
    files::{
        CreateFileLink, Direction, FileLink, FsOperation, FsReply, MAX_LINKED_BYTES, Uploaded,
    },
};
use capsid_protocol::fs::{Entry, Kind, MAX_DATA_BYTES, MAX_MODE};
use futures_util::{TryStreamExt as _, stream};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::{io::AsyncReadExt as _, task};
use tokio_util::io::StreamReader;

use crate::{
    ApiState, Connection,
    access::{Access, Routes, record},
    control::file_links as control,
};

// How long a client may take to send a piece of a file.
const PIECE_TIMEOUT: Duration = Duration::from_mins(1);

async fn create(
    state: ApiState,
    connection: Connection,
    Path(target): Path<String>,
    Json(create): Json<CreateFileLink>,
) -> Result<Json<FileLink>> {
    let origin = connection
        .as_ref()
        .and_then(|Extension(ConnectInfo(peer))| peer.origin())
        .ok_or_else(|| {
            Error::conflict(
                "a link to a file leads through a route to the API, and this request came \
                 without one; `capsid cp` copies files too",
            )
        })?;
    let caller = state.caller()?.clone();
    let (link, expires_at) = state
        .call(control::Create {
            caller,
            target,
            create: Valid::create(create)?,
        })
        .await?;
    Ok(Json(FileLink {
        url: format!("{origin}{}", route::file_link(link)),
        expires_at,
    }))
}

// A file that a link leads to, which its use reaches as who made the link.
struct Linked {
    state: ApiState,

    instance: String,

    path: String,
}

impl Linked {
    async fn open(state: ApiState, link: String, direction: Direction) -> Result<Self> {
        // A follower may not have applied yet that the link's maker lost a role.
        state.leadership.read_index().await?;
        let control::Opened {
            caller,
            instance,
            path,
        } = state
            .controller
            .call(control::Open { link, direction })
            .await?;
        state.rates.admit(&caller)?;
        Ok(Self {
            state: ApiState {
                caller: Some(Arc::new(caller)),
                ..state
            },
            instance: instance.to_string(),
            path,
        })
    }

    async fn run(&self, operation: FsOperation) -> Result<FsReply> {
        self.state
            .file_operation(self.instance.clone(), None, operation)
            .await
    }

    async fn stat(&self, follow: bool) -> Result<Entry> {
        let path = self.path.clone();
        match self.run(FsOperation::Stat { path, follow }).await? {
            FsReply::Stat { entry } => Ok(entry),
            _ => Err(Error::internal("a stat described no file")),
        }
    }

    async fn read(&self, offset: u64, length: u64) -> Result<Vec<u8>> {
        let path = self.path.clone();
        let read = FsOperation::Read {
            path,
            offset,
            length,
        };
        match self.run(read).await? {
            FsReply::Read { data, .. } if !data.is_empty() => Ok(data),
            FsReply::Read { .. } => Err(Error::conflict("the file got shorter while it was read")),
            _ => Err(Error::internal("a read returned no data")),
        }
    }

    // Writes the body beside the file and moves it there once all of it
    // arrived.
    async fn replace(&self, body: Body) -> Result<u64> {
        let mode = match self.stat(false).await {
            Ok(entry) if entry.kind == Kind::Directory => {
                return Err(Error::conflict(format!("{} is a directory", self.path)));
            }
            Ok(entry) if entry.kind == Kind::File => Some(entry.mode & MAX_MODE),
            Ok(_) => None,
            Err(error) if error.is_not_found() => None,
            Err(error) => return Err(error),
        };
        let directory = self.path.rsplit_once('/').map_or("", |(parent, _)| parent);
        let part = format!("{directory}/.capsid-{}", RequestId::new());
        let written = async {
            let bytes = self.receive(&part, mode, body).await?;
            self.run(FsOperation::Rename {
                from: part.clone(),
                to: self.path.clone(),
            })
            .await?;
            Ok(bytes)
        }
        .await;
        if written.is_err() {
            let remove = FsOperation::Remove {
                path: part,
                recursive: false,
                missing_ok: true,
            };
            // What failed first says more.
            let _ = self.run(remove).await;
        }
        written
    }

    async fn receive(&self, part: &str, mode: Option<u32>, body: Body) -> Result<u64> {
        let mut body = StreamReader::new(body.into_data_stream().map_err(io::Error::other));
        let mut written = 0;
        loop {
            let mut data = Vec::new();
            with_deadline(PIECE_TIMEOUT, "a piece of the upload", async {
                (&mut body)
                    .take(MAX_DATA_BYTES)
                    .read_to_end(&mut data)
                    .await
            })
            .await??;
            let read = len_u64(data.len());
            if written + read > MAX_LINKED_BYTES {
                return Err(too_large());
            }

            // An empty file takes a write too.
            if read > 0 || written == 0 {
                self.run(FsOperation::Write {
                    path: part.to_owned(),
                    offset: written,
                    data,
                    create: true,
                    truncate: written == 0,
                    mode,
                })
                .await?;
            }

            written += read;
            if read < MAX_DATA_BYTES {
                return Ok(written);
            }
        }
    }
}

fn too_large() -> Error {
    Error::invalid(format!(
        "a link carries at most {} MiB; `capsid cp` has no limit",
        MAX_LINKED_BYTES / MIB
    ))
}

async fn download(state: ApiState, Path(link): Path<String>) -> Result<Response> {
    let file = Linked::open(state, link, Direction::Download).await?;
    let permit = file.state.session(&file.state.copies, "file copy")?;
    let entry = file.stat(true).await?;
    if entry.kind != Kind::File {
        return Err(Error::conflict(format!(
            "{} is no file; make an archive of a directory first",
            file.path
        )));
    }

    if entry.size > MAX_LINKED_BYTES {
        return Err(too_large());
    }

    let name = file.path.rsplit('/').next().unwrap_or_default();
    // The sandbox wrote the file, so no browser may show it as a page of the
    // API's host.
    let headers = [
        (header::CONTENT_TYPE, OCTET_STREAM.to_owned()),
        (header::CONTENT_LENGTH, entry.size.to_string()),
        (
            header::CONTENT_DISPOSITION,
            format!(
                "attachment; filename*=UTF-8''{}",
                utf8_percent_encode(name, NON_ALPHANUMERIC)
            ),
        ),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
        (header::CACHE_CONTROL, "no-store".to_owned()),
    ];
    let pieces = stream::try_unfold(
        (file, permit, 0),
        move |(file, permit, offset)| async move {
            if offset == entry.size {
                return Ok::<_, Error>(None);
            }

            let length = MAX_DATA_BYTES.min(entry.size - offset);
            let data = file.read(offset, length).await?;
            let next = offset + len_u64(data.len());
            Ok(Some((data, (file, permit, next))))
        },
    );
    Ok((headers, Body::from_stream(pieces)).into_response())
}

async fn upload(state: ApiState, Path(link): Path<String>, body: Body) -> Result<Json<Uploaded>> {
    let file = Linked::open(state, link, Direction::Upload).await?;
    let permit = file.state.session(&file.state.copies, "file copy")?;
    // It goes on without the client, to remove what arrived before that left.
    let replace = task::spawn(async move {
        let _permit = permit;
        file.replace(body).await
    });
    let bytes = replace
        .await
        .map_err(|error| Error::internal("the upload stopped").with_source(error))??;
    Ok(Json(Uploaded { bytes }))
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::INSTANCE_FILE_LINKS,
            record(ObjectKind::Instance).exec(),
            post(create),
        )
        // The link is the credential.
        .route(route::FILE_LINK, Access::Open, get(download).put(upload))
}
