use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_core::{
    len_u64,
    units::{MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_model::{
    Selector, Validate as _,
    api::route,
    files::{CreateFileLink, Direction, FileLink, FsOperation, FsReply},
};
use capsid_protocol::fs::{Entry, Kind, MAX_DATA_BYTES};
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock, Extensions},
    tool, tool_router,
};
use serde::Serialize;
use serde_json::{Value, json};

use crate::{
    cli::parse,
    instance::files::Files,
    mcp::{Call, Tools, input, shell::quote, text},
};

// Clients scale a picture down themselves, from at least this size.
const MAX_PICTURE_BYTES: u64 = 4 * MIB;

#[derive(Serialize)]
struct Read {
    encoding: &'static str,

    content: String,

    bytes: u64,

    end: bool,
}

// A command that carries a file past the model, for the agent's own shell.
#[derive(Serialize)]
struct Transfer {
    command: String,

    #[serde(flatten)]
    link: Option<FileLink>,
}

#[tool_router(router = file_tools, vis = "pub(crate)")]
impl Tools {
    #[tool(
        title = "Describe a file",
        description = "Describe a file, directory, or symlink in a running sandbox: kind, size, mode, owner, and modification time. A final symlink is described itself unless follow is set.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fs_stat(
        &self,
        Parameters(input): Parameters<input::Stat>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::stat).await
    }

    #[tool(
        title = "List a directory",
        description = "List a directory in a running sandbox, in name order.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fs_list(
        &self,
        Parameters(input): Parameters<input::Path>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::list_directory).await
    }

    #[tool(
        title = "Read a file",
        description = "Read a file in a running sandbox, up to 1 MiB at a time. Returns the content as text when it is UTF-8 and as base64 otherwise, with `end` saying whether the file ends there; read on from offset + bytes when it doesn't. A PNG, JPEG, GIF, or WebP of up to 4 MiB comes whole, as a picture to look at, unless offset or length is set.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fs_read(
        &self,
        Parameters(input): Parameters<input::Read>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer_with(&extensions, input, Call::read_file).await
    }

    #[tool(
        title = "Write a file",
        description = "Write a file in a running sandbox, making it or replacing what it held; with append, add to its end. The parent directory must exist.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn fs_write(
        &self,
        Parameters(input): Parameters<input::Write>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::write_file).await
    }

    #[tool(
        title = "Get a file out",
        description = "Get a command that copies one file out of a sandbox, such as a model, a video, or an archive. Run it in your own shell; the file doesn't pass through the conversation. When the answer has a url, a person can open it to download the file, until expires_at. For a directory, make an archive with sandbox_exec first.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fs_download(
        &self,
        Parameters(input): Parameters<input::Transfer>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::download).await
    }

    #[tool(
        title = "Put a file in",
        description = "Get a command that copies one file into a sandbox, replacing what is at the path. Run it in your own shell; the file doesn't pass through the conversation. The parent directory must exist. For many files, send an archive and unpack it with sandbox_exec.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fs_upload(
        &self,
        Parameters(input): Parameters<input::Transfer>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::upload).await
    }

    #[tool(
        title = "Set permissions",
        description = "Set the permission bits of a file or directory in a running sandbox, following a final symlink.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fs_chmod(
        &self,
        Parameters(input): Parameters<input::Chmod>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::chmod).await
    }

    #[tool(
        title = "Make a directory",
        description = "Make a directory in a running sandbox; with parents, also the missing ones above it.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fs_mkdir(
        &self,
        Parameters(input): Parameters<input::Mkdir>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::mkdir).await
    }

    #[tool(
        title = "Remove a file",
        description = "Remove a file, a symlink, or an empty directory in a running sandbox; with recursive, a directory and everything in it.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fs_remove(
        &self,
        Parameters(input): Parameters<input::Remove>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::remove_file).await
    }

    #[tool(
        title = "Rename a file",
        description = "Rename a file or directory in a running sandbox, replacing a file at the new path.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn fs_rename(
        &self,
        Parameters(input): Parameters<input::Rename>,
        extensions: Extensions,
    ) -> CallToolResult {
        self.answer(&extensions, input, Call::rename).await
    }
}

impl Call {
    async fn files(&self, sandbox: &str) -> Result<Files<'_>> {
        Files::of(&self.client, &self.wake(sandbox).await?)
    }

    async fn stat(self, input: input::Stat) -> Result<Entry> {
        let files = self.files(&input.sandbox).await?;
        files.stat(&input.path, input.follow).await
    }

    async fn list_directory(self, input: input::Path) -> Result<Vec<Entry>> {
        self.files(&input.sandbox).await?.list(&input.path).await
    }

    async fn read_file(self, input: input::Read) -> Result<Vec<ContentBlock>> {
        let files = self.files(&input.sandbox).await?;
        let length = input.length.unwrap_or(MAX_DATA_BYTES);
        let offset = input.offset.unwrap_or_default();
        let (data, end) = files.read(&input.path, offset, length).await?;
        let whole = input.offset.is_none() && input.length.is_none();
        match picture_type(&data) {
            Some(kind) if whole => {
                let data = rest_of(&files, &input.path, data, end).await?;
                let about = json!({ "type": kind, "bytes": data.len() });
                Ok(vec![text(&about)?, block(kind, &data)])
            }
            _ => Ok(vec![text(&read_reply(data, end))?]),
        }
    }

    async fn write_file(self, input: input::Write) -> Result<Value> {
        let data = match input.encoding {
            input::Encoding::Text => input.content.into_bytes(),
            input::Encoding::Base64 => STANDARD
                .decode(&input.content)
                .map_err(|error| Error::invalid("content is not base64").with_source(error))?,
        };
        let files = self.files(&input.sandbox).await?;
        let start = if input.append {
            files.append_offset(&input.path).await?
        } else {
            0
        };
        // An empty write still makes or empties the file.
        let pieces = data
            .chunks(bytes_usize(MAX_DATA_BYTES))
            .chain(data.is_empty().then_some(&[][..]));
        let mut offset = start;
        for piece in pieces {
            let truncate = offset == start && !input.append;
            files
                .write_at(&input.path, offset, piece.to_vec(), truncate)
                .await?;
            offset += len_u64(piece.len());
        }
        Ok(json!({ "bytes": data.len() }))
    }

    async fn download(self, input: input::Transfer) -> Result<Transfer> {
        let entry = self
            .files(&input.sandbox)
            .await?
            .stat(&input.path, true)
            .await?;
        if entry.kind != Kind::File {
            return Err(Error::conflict(format!(
                "{} is no file; make an archive of a directory first",
                input.path
            )));
        }
        self.transfer(input, Direction::Download).await
    }

    async fn upload(self, input: input::Transfer) -> Result<Transfer> {
        self.wake(&input.sandbox).await?;
        self.transfer(input, Direction::Upload).await
    }

    async fn transfer(self, input: input::Transfer, direction: Direction) -> Result<Transfer> {
        let input::Transfer {
            sandbox,
            path,
            local,
        } = input;
        let create = CreateFileLink {
            direction,
            path: path.clone(),
        };
        create.validate()?;
        let name = path.rsplit('/').next().unwrap_or_default();
        let local = local.as_deref().unwrap_or(name);
        // `capsid cp` would take it for a sandbox's file, and both commands
        // could take it for an option.
        let local = if local.starts_with('/') {
            local.to_owned()
        } else {
            format!("./{local}")
        };
        let here = quote(&local);
        let Some(cli) = &self.cli else {
            let route = route::instance_file_links(&Selector::create(&sandbox)?);
            let link: FileLink = self.client.post(&route, &create).await?;
            let url = quote(&link.url);
            return Ok(Transfer {
                command: match direction {
                    Direction::Download => format!("curl -fSs -o {here} {url}"),
                    Direction::Upload => format!("curl -fSs -T {here} {url}"),
                },
                link: Some(link),
            });
        };
        let there = format!("{sandbox}:{path}");
        let there = quote(&there);
        Ok(Transfer {
            command: match direction {
                Direction::Download => format!("{cli} cp {there} {here}"),
                Direction::Upload => format!("{cli} cp {here} {there}"),
            },
            link: None,
        })
    }

    async fn chmod(self, input: input::Chmod) -> Result<FsReply> {
        let operation = FsOperation::Set {
            path: input.path,
            mode: Some(parse::mode(&input.mode)?),
            size: None,
            times: None,
        };
        self.files(&input.sandbox).await?.call(operation).await
    }

    async fn mkdir(self, input: input::Mkdir) -> Result<FsReply> {
        let operation = FsOperation::Mkdir {
            path: input.path,
            parents: input.parents,
        };
        self.files(&input.sandbox).await?.call(operation).await
    }

    async fn remove_file(self, input: input::Remove) -> Result<FsReply> {
        let operation = FsOperation::Remove {
            path: input.path,
            recursive: input.recursive,
            missing_ok: input.missing_ok,
        };
        self.files(&input.sandbox).await?.call(operation).await
    }

    async fn rename(self, input: input::Rename) -> Result<FsReply> {
        let operation = FsOperation::Rename {
            from: input.from,
            to: input.to,
        };
        self.files(&input.sandbox).await?.call(operation).await
    }
}

fn read_reply(data: Vec<u8>, end: bool) -> Read {
    let bytes = len_u64(data.len());
    match String::from_utf8(data) {
        Ok(content) => Read {
            encoding: "text",
            content,
            bytes,
            end,
        },
        Err(error) => Read {
            encoding: "base64",
            content: STANDARD.encode(error.into_bytes()),
            bytes,
            end,
        },
    }
}

// The media type of the pictures that models can look at.
fn picture_type(data: &[u8]) -> Option<&'static str> {
    match data {
        [0x89, b'P', b'N', b'G', b'\r', b'\n', 0x1a, b'\n', ..] => Some("image/png"),
        [0xff, 0xd8, 0xff, ..] => Some("image/jpeg"),
        [b'G', b'I', b'F', b'8', b'7' | b'9', b'a', ..] => Some("image/gif"),
        [
            b'R',
            b'I',
            b'F',
            b'F',
            _,
            _,
            _,
            _,
            b'W',
            b'E',
            b'B',
            b'P',
            ..,
        ] => Some("image/webp"),
        _ => None,
    }
}

// The picture in a file, passed on as it is; nothing here decodes what a
// sandbox wrote.
pub(crate) async fn picture(files: &Files<'_>, path: &str) -> Result<ContentBlock> {
    let (data, end) = files.read(path, 0, MAX_DATA_BYTES).await?;
    let kind =
        picture_type(&data).ok_or_else(|| Error::invalid(format!("{path} is no picture")))?;
    Ok(block(kind, &rest_of(files, path, data, end).await?))
}

fn block(kind: &str, data: &[u8]) -> ContentBlock {
    ContentBlock::image(STANDARD.encode(data), kind)
}

// A whole picture, of which `data` was read.
async fn rest_of(
    files: &Files<'_>,
    path: &str,
    mut data: Vec<u8>,
    mut end: bool,
) -> Result<Vec<u8>> {
    while !end {
        let read = len_u64(data.len());
        if read >= MAX_PICTURE_BYTES {
            return Err(Error::invalid(format!(
                "the picture has over {} MiB; make a smaller one in the sandbox, or set length to \
                 read its bytes",
                MAX_PICTURE_BYTES / MIB
            )));
        }

        let (piece, last) = files.read(path, read, MAX_DATA_BYTES).await?;
        // A file that got shorter meanwhile has no more to read.
        end = last || piece.is_empty();
        data.extend(piece);
    }

    Ok(data)
}
