use std::{
    io::{self, Read, Write},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_core::{Category, len_u64};
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Selector,
    api::{FsOperation, FsReply, FsRequest, route},
};
use capsid_protocol::fs::{Entry, Kind, MAX_DATA_BYTES};
use clap::{Args, Subcommand};

use crate::output::{Output, Table};

#[derive(Args)]
pub(crate) struct FsArgs {
    #[command(subcommand)]
    command: FsCommand,

    #[arg(long, global = true, help = "Act only while this attempt runs")]
    attempt: Option<AttemptId>,
}

#[derive(Subcommand)]
enum FsCommand {
    #[command(about = "Describe a file, directory, or symlink, without following it")]
    Stat { target: Selector, path: String },

    #[command(about = "List a directory's entries in name order")]
    Ls { target: Selector, path: String },

    #[command(about = "Print a file's bytes, or a range of them")]
    Cat {
        target: Selector,

        path: String,

        #[arg(long, default_value_t = 0)]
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

        #[arg(long)]
        append: bool,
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

pub(crate) struct Files<'a> {
    pub(crate) client: &'a Client,

    pub(crate) target: Selector,

    pub(crate) attempt: Option<AttemptId>,
}

impl Files<'_> {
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

    pub(crate) async fn stat(&self, path: &str) -> Result<Entry> {
        match self.call(FsOperation::Stat { path: path.into() }).await? {
            FsReply::Stat { entry } => Ok(entry),
            reply => Err(unexpected(&reply)),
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
        FsCommand::Stat { target, path } => {
            let entry = files(target).stat(&path).await?;
            output.describe(&entry)?;
        }
        FsCommand::Ls { target, path } => {
            let entries = files(target).list(&path).await?;
            let mut table = Table::new("NAME\tKIND\tSIZE\tMODE\tOWNER");
            for entry in &entries {
                table.row(format_args!(
                    "{}\t{}\t{}\t{:o}\t{}:{}",
                    entry.name,
                    kind(entry.kind),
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
        } => write(&files(target), &path, append).await?,
        FsCommand::Mkdir {
            target,
            path,
            parents,
        } => {
            let reply = files(target)
                .call(FsOperation::Mkdir { path, parents })
                .await?;
            done(&reply, output)?;
        }
        FsCommand::Rm {
            target,
            path,
            recursive,
            force,
        } => {
            let operation = FsOperation::Remove {
                path,
                recursive,
                missing_ok: force,
            };
            done(&files(target).call(operation).await?, output)?;
        }
        FsCommand::Mv { target, from, to } => {
            let reply = files(target).call(FsOperation::Rename { from, to }).await?;
            done(&reply, output)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

// Reads the range a megabyte at a time: raw bytes to stdout, or under
// `--json` one reply with all of them.
async fn cat(
    files: &Files<'_>,
    path: &str,
    mut offset: u64,
    length: Option<u64>,
    output: Output,
) -> Result<()> {
    let mut left = length.unwrap_or(u64::MAX);
    let mut all = Vec::new();
    let mut stdout = io::stdout().lock();
    loop {
        let operation = FsOperation::Read {
            path: path.into(),
            offset,
            length: left.min(MAX_DATA_BYTES),
        };
        let (data, end) = match files.call(operation).await? {
            FsReply::Read { data, end } => (data, end),
            reply => return Err(unexpected(&reply)),
        };
        offset += len_u64(data.len());
        left -= len_u64(data.len());
        if output.json {
            all.extend_from_slice(&data);
        } else {
            stdout.write_all(&data)?;
        }

        if end || left == 0 || data.is_empty() {
            if output.json {
                output.describe(&FsReply::Read { data: all, end })?;
            }

            stdout.flush()?;
            return Ok(());
        }
    }
}

// Writes stdin a megabyte at a time: the first piece replaces the file, or
// goes after its end with `append`.
async fn write(files: &Files<'_>, path: &str, append: bool) -> Result<()> {
    let mut offset = if append {
        match files.stat(path).await {
            Ok(entry) => entry.size,
            Err(error) if error.category() == Category::NotFound => 0,
            Err(error) => return Err(error),
        }
    } else {
        0
    };
    let mut input = io::stdin().lock();
    let mut first = true;
    loop {
        let mut data = Vec::new();
        (&mut input).take(MAX_DATA_BYTES).read_to_end(&mut data)?;
        if data.is_empty() && !first {
            return Ok(());
        }

        let length = len_u64(data.len());
        let operation = FsOperation::Write {
            path: path.into(),
            offset,
            data,
            create: true,
            truncate: first && !append,
        };
        files.call(operation).await?;
        offset += length;
        first = false;
        if length < MAX_DATA_BYTES {
            return Ok(());
        }
    }
}

fn done(reply: &FsReply, output: Output) -> Result<()> {
    if output.json {
        output.describe(reply)?;
    }
    Ok(())
}

fn kind(kind: Kind) -> &'static str {
    match kind {
        Kind::File => "file",
        Kind::Directory => "directory",
        Kind::Symlink => "symlink",
        Kind::Other => "other",
    }
}

fn unexpected(reply: &FsReply) -> Error {
    Error::internal(format!("unexpected file reply: {reply:?}"))
}
