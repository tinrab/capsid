use std::{
    io::{self, Read, Write},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Instance, Selector,
    api::route,
    files::{FsOperation, FsReply, FsRequest},
};
use capsid_protocol::fs::{Entry, MAX_DATA_BYTES};
use clap::{Args, Subcommand};
use serde::Serialize;

use crate::{
    cli::parse,
    output::{Output, Table},
};

#[derive(Args)]
pub(crate) struct FsArgs {
    #[command(subcommand)]
    command: FsCommand,

    #[arg(long, global = true, help = "Act only while this attempt runs")]
    attempt: Option<AttemptId>,
}

#[derive(Subcommand)]
enum FsCommand {
    #[command(about = "Describe a file, directory, or symlink")]
    Stat {
        target: Selector,

        path: String,

        #[arg(short = 'L', long, help = "Follow a final symlink inside the sandbox")]
        follow: bool,
    },

    #[command(about = "List a directory's entries in name order")]
    Ls { target: Selector, path: String },

    #[command(about = "Print a file's bytes, or a range of them")]
    Cat {
        target: Selector,

        path: String,

        #[arg(long, default_value_t = 0, help = "Start at this byte")]
        offset: u64,

        #[arg(
            long,
            help = "The most bytes to print; the whole rest of the file by default"
        )]
        length: Option<u64>,
    },

    #[command(about = "Write standard input to a file, replacing it unless --append")]
    Write {
        target: Selector,

        path: String,

        #[arg(long, help = "Add to the end of the file")]
        append: bool,
    },

    #[command(about = "Set a file's permission bits, following a final symlink")]
    Chmod {
        target: Selector,

        #[arg(value_parser = parse::mode, help = "Octal permission bits, such as 640")]
        mode: u32,

        path: String,
    },

    #[command(about = "Make a directory")]
    Mkdir {
        target: Selector,

        path: String,

        #[arg(
            short,
            long,
            help = "Make missing parents, and accept a directory that is there"
        )]
        parents: bool,
    },

    #[command(about = "Remove a file, a symlink, or an empty directory")]
    Rm {
        target: Selector,

        path: String,

        #[arg(short, long, help = "Remove a directory and everything in it")]
        recursive: bool,

        #[arg(short, long, help = "Accept a path that is gone")]
        force: bool,
    },

    #[command(about = "Rename a file or directory, replacing a file at the new name")]
    Mv {
        target: Selector,

        from: String,

        to: String,
    },
}

#[derive(Serialize)]
struct Written<'a> {
    path: &'a str,

    bytes: u64,
}

pub(crate) struct Files<'a> {
    pub(crate) client: &'a Client,

    pub(crate) target: Selector,

    pub(crate) attempt: Option<AttemptId>,
}

impl<'a> Files<'a> {
    // The files of `instance`'s current attempt.
    pub(crate) fn of(client: &'a Client, instance: &Instance) -> Result<Self> {
        Ok(Self {
            client,
            target: instance.id.to_string().parse()?,
            attempt: Some(instance.attempt),
        })
    }

    pub(crate) async fn call(&self, operation: FsOperation) -> Result<FsReply> {
        Ok(self
            .client
            .post(
                &route::instance_fs(&self.target),
                &FsRequest {
                    expected_attempt: self.attempt,
                    operation,
                },
            )
            .await?)
    }

    pub(crate) async fn stat(&self, path: &str, follow: bool) -> Result<Entry> {
        let operation = FsOperation::Stat {
            path: path.into(),
            follow,
        };
        match self.call(operation).await? {
            FsReply::Stat { entry } => Ok(entry),
            reply => Err(unexpected(&reply)),
        }
    }

    // Up to `length` bytes from `offset`, at most a megabyte, and whether the
    // file ends with them.
    pub(crate) async fn read(
        &self,
        path: &str,
        offset: u64,
        length: u64,
    ) -> Result<(Vec<u8>, bool)> {
        let operation = FsOperation::Read {
            path: path.into(),
            offset,
            length,
        };
        match self.call(operation).await? {
            FsReply::Read { data, end } => Ok((data, end)),
            reply => Err(unexpected(&reply)),
        }
    }

    // Copies up to `length` bytes from `offset` to `target`, and says whether
    // the file ends with them.
    pub(crate) async fn copy_to(
        &self,
        path: &str,
        mut offset: u64,
        length: Option<u64>,
        target: &mut impl Write,
    ) -> Result<bool> {
        let mut left = length.unwrap_or(u64::MAX);
        loop {
            let (data, end) = self.read(path, offset, left.min(MAX_DATA_BYTES)).await?;
            offset += len_u64(data.len());
            left -= len_u64(data.len());
            target.write_all(&data)?;
            if end || left == 0 || data.is_empty() {
                target.flush()?;
                return Ok(end);
            }
        }
    }

    // Writes up to a megabyte at `offset`, making the file if it's missing.
    pub(crate) async fn write_at(
        &self,
        path: &str,
        offset: u64,
        data: Vec<u8>,
        truncate: bool,
    ) -> Result<()> {
        let operation = FsOperation::Write {
            path: path.into(),
            offset,
            data,
            create: true,
            truncate,
            mode: None,
        };
        self.call(operation).await?;
        Ok(())
    }

    // Where an append starts: the size of the file, or of what a symlink there
    // leads to, or 0 when it's missing.
    pub(crate) async fn append_offset(&self, path: &str) -> Result<u64> {
        match self.stat(path, true).await {
            Ok(entry) => Ok(entry.size),
            Err(error) if error.is_not_found() => Ok(0),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn list(&self, path: &str) -> Result<Vec<Entry>> {
        let mut entries = Vec::new();
        let mut after = None;
        loop {
            let operation = FsOperation::List {
                path: path.into(),
                after,
            };
            let (page, next) = match self.call(operation).await? {
                FsReply::Listed { entries, next } => (entries, next),
                reply => return Err(unexpected(&reply)),
            };
            entries.extend(page);
            match next {
                Some(next) => after = Some(next),
                None => return Ok(entries),
            }
        }
    }
}

pub(crate) async fn run(args: FsArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let files = |target: Selector| Files {
        client,
        target,
        attempt: args.attempt,
    };
    match args.command {
        FsCommand::Stat {
            target,
            path,
            follow,
        } => {
            let entry = files(target).stat(&path, follow).await?;
            output.describe(&entry)?;
        }
        FsCommand::Ls { target, path } => {
            let entries = files(target).list(&path).await?;
            let mut table = Table::new("NAME\tKIND\tBYTES\tMODE\tOWNER");
            for entry in &entries {
                table.row(format_args!(
                    "{}\t{}\t{}\t{:o}\t{}:{}",
                    entry.name,
                    entry.kind.as_str(),
                    entry.size,
                    entry.mode,
                    entry.uid,
                    entry.gid
                ));
            }

            output.table(&entries, table)?;
        }
        FsCommand::Cat {
            target,
            path,
            offset,
            length,
        } => cat(&files(target), &path, offset, length, output).await?,
        FsCommand::Write {
            target,
            path,
            append,
        } => {
            let bytes = write(&files(target), &path, append).await?;
            let written = Written { path: &path, bytes };
            output.line(&written, &path)?;
        }
        FsCommand::Chmod { target, mode, path } => {
            let operation = FsOperation::Set {
                path: path.clone(),
                mode: Some(mode),
                size: None,
                times: None,
            };
            done(&files(target).call(operation).await?, &path, output)?;
        }
        FsCommand::Mkdir {
            target,
            path,
            parents,
        } => {
            let operation = FsOperation::Mkdir {
                path: path.clone(),
                parents,
            };
            done(&files(target).call(operation).await?, &path, output)?;
        }
        FsCommand::Rm {
            target,
            path,
            recursive,
            force,
        } => {
            let operation = FsOperation::Remove {
                path: path.clone(),
                recursive,
                missing_ok: force,
            };
            done(&files(target).call(operation).await?, &path, output)?;
        }
        FsCommand::Mv { target, from, to } => {
            let operation = FsOperation::Rename {
                from,
                to: to.clone(),
            };
            done(&files(target).call(operation).await?, &to, output)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

// Reads the range a megabyte at a time: raw bytes to stdout, or under
// `--json` one reply with all of them.
async fn cat(
    files: &Files<'_>,
    path: &str,
    offset: u64,
    length: Option<u64>,
    output: Output,
) -> Result<()> {
    if !output.json {
        files
            .copy_to(path, offset, length, &mut io::stdout().lock())
            .await?;
        return Ok(());
    }

    let mut data = Vec::new();
    let end = files.copy_to(path, offset, length, &mut data).await?;
    output.describe(&FsReply::Read { data, end })?;
    Ok(())
}

// Writes stdin a megabyte at a time: the first piece replaces the file, or
// goes after its end with `append`. Answers how many bytes it wrote.
async fn write(files: &Files<'_>, path: &str, append: bool) -> Result<u64> {
    let start = if append {
        files.append_offset(path).await?
    } else {
        0
    };
    let mut offset = start;
    let mut input = io::stdin().lock();
    let mut first = true;
    loop {
        let mut data = Vec::new();
        (&mut input).take(MAX_DATA_BYTES).read_to_end(&mut data)?;
        if data.is_empty() && !first {
            return Ok(offset - start);
        }

        let length = len_u64(data.len());
        files.write_at(path, offset, data, first && !append).await?;
        offset += length;
        first = false;
        if length < MAX_DATA_BYTES {
            return Ok(offset - start);
        }
    }
}

fn done(reply: &FsReply, path: &str, output: Output) -> Result<()> {
    output.line(reply, path)?;
    Ok(())
}

fn unexpected(reply: &FsReply) -> Error {
    Error::internal(format!("unexpected file reply: {reply:?}"))
}
