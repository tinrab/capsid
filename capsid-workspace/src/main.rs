mod conversion;
mod journal;
mod service;

use std::{
    io::{self, Read as _},
    os::{fd::AsFd as _, unix::process::CommandExt as _},
    path::PathBuf,
    process::{Command, ExitCode},
};

use capsid_core::ErrorReport;
use capsid_guest::{Error, Result, boot};
use capsid_protocol::{AttemptId, workspace::is_storage_uid};
use clap::{Parser, Subcommand, ValueEnum};
use nix::{
    sched::{CloneFlags, unshare},
    sys::signal::SigSet,
};
use rustix::{
    mount::{MountPropagationFlags, mount_bind, mount_change},
    process::{
        self, Gid, Resource, Rlimit, Signal, Uid, chdir, chroot, getppid,
        set_parent_process_death_signal, setrlimit,
    },
    stdio::dup2_stdin,
    thread::{set_thread_gid, set_thread_groups, set_thread_uid},
};

const SFTP_SERVER: &str = "/bin/sftp-server";

const SESSION_GATE: u8 = b'G';

const MAX_SESSION_FILES: u64 = 64;

#[derive(Parser)]
#[command(name = "capsid-workspace", about = "Shared workspace storage service")]
struct Arguments {
    #[command(subcommand)]
    command: Mode,
}

#[derive(Subcommand)]
enum Mode {
    Serve {
        #[arg(default_value = "/storage")]
        root: PathBuf,

        #[arg(default_value = SFTP_SERVER)]
        sftp_server: PathBuf,
    },

    #[command(hide = true)]
    Session(SessionArguments),
}

#[derive(clap::Args)]
struct SessionArguments {
    root: PathBuf,

    uid: u32,

    #[arg(value_enum)]
    role: Role,

    parent: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum Role {
    Reader,
    Writer,
}

impl Role {
    pub(crate) fn argument(self) -> &'static str {
        match self {
            Self::Reader => "reader",
            Self::Writer => "writer",
        }
    }
}

fn guest_attempt() -> Result<AttemptId> {
    Ok(boot::load()
        .map_err(|error| {
            Error::invalid("workspace runtime requires a Capsid guest boot").with_source(error)
        })?
        .attempt)
}

fn check_parent(parent: u32, message: &'static str) -> Result<()> {
    set_parent_process_death_signal(Some(Signal::KILL))?;
    if getppid().is_none_or(|pid| pid.as_raw_pid().unsigned_abs() != parent) {
        return Err(Error::conflict(message));
    }
    Ok(())
}

fn session(arguments: &SessionArguments) -> Result<()> {
    check_parent(
        arguments.parent,
        "storage session parent changed before authorization",
    )?;
    let mut token = [0];
    io::stdin().read_exact(&mut token)?;
    if token != [SESSION_GATE] {
        return Err(Error::invalid("invalid storage session authorization"));
    }

    let uid = arguments.uid;
    if !is_storage_uid(uid) {
        return Err(Error::invalid("invalid storage session authority"));
    }

    SigSet::empty().thread_set_mask().map_err(io::Error::from)?;
    let socket = io::stdout().as_fd().try_clone_to_owned()?;
    dup2_stdin(&socket)?;
    // The backing volume retains nodev. This one device is visible only in
    // the session's private namespace, which disappears with the process.
    unshare(CloneFlags::CLONE_NEWNS).map_err(io::Error::from)?;
    mount_change(
        "/",
        MountPropagationFlags::REC | MountPropagationFlags::PRIVATE,
    )?;
    mount_bind("/dev/null", &arguments.root.join("dev/null"))?;
    chroot(&arguments.root)?;
    chdir("/data")?;
    // A session runs on one thread until it becomes the SFTP server, so the
    // thread's credentials are the process's.
    set_thread_groups(&[])?;
    set_thread_gid(Gid::from_raw(uid))?;
    set_thread_uid(Uid::from_raw(uid))?;
    // Linux clears the parent-death signal when credentials change.
    check_parent(
        arguments.parent,
        "storage session owner ended during privilege drop",
    )?;
    setrlimit(
        Resource::Nofile,
        Rlimit {
            current: Some(MAX_SESSION_FILES),
            maximum: Some(MAX_SESSION_FILES),
        },
    )?;
    let mut command = Command::new(SFTP_SERVER);
    command.args(["-e", "-d", "/data", "-u", "0077"]);
    if arguments.role == Role::Reader {
        command.arg("-R");
    }
    Err(command.env_clear().exec().into())
}

fn run(arguments: Arguments) -> Result<()> {
    let attempt = guest_attempt()?;
    if process::getpid().is_init() || !process::geteuid().is_root() {
        return Err(Error::invalid(
            "workspace service must run as a root application inside its guest",
        ));
    }
    match arguments.command {
        Mode::Session(arguments) => session(&arguments),
        Mode::Serve { root, sftp_server } => {
            service::Service::open(&root, &sftp_server, attempt)?.run()
        }
    }
}

fn main() -> ExitCode {
    match run(Arguments::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("capsid-workspace: {}", error.report());
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_role_arguments_parse_back_to_the_same_role() {
        for role in [Role::Reader, Role::Writer] {
            assert_eq!(Role::from_str(role.argument(), false), Ok(role));
        }
    }
}
