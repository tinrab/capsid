//! Guest-only shared-workspace storage and confined SFTP session execution.

use std::env;
use std::fs;
use std::io;
use std::os::fd::AsFd as _;
use std::os::unix::process::CommandExt as _;
use std::path::Path;
use std::process::Command;

use nix::sys::signal::SigSet;
use nix::unistd::{self, Gid, Pid, Uid};

mod journal;
mod service;

fn guest_attempt() -> io::Result<String> {
    let cmdline = fs::read_to_string("/proc/cmdline")?;
    let attempt = cmdline
        .split_whitespace()
        .find_map(|part| part.strip_prefix("cell.attempt="))
        .ok_or_else(|| io::Error::other("workspace runtime requires a Cell guest boot"))?;
    journal::identity(attempt)?;
    Ok(attempt.to_owned())
}

fn session(args: &[String]) -> io::Result<()> {
    use std::io::Read as _;
    let parent = args[5].parse::<u32>().map_err(io::Error::other)?;
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    if unistd::getppid().as_raw() as u32 != parent {
        return Err(io::Error::other(
            "storage session parent changed before authorization",
        ));
    }
    let mut token = [0];
    io::stdin().read_exact(&mut token)?;
    if token != *b"G" {
        return Err(io::Error::other("invalid storage session authorization"));
    }
    let uid = args[3].parse::<u32>().map_err(io::Error::other)?;
    if uid < 1_000_000 || uid == u32::MAX || !matches!(args[4].as_str(), "reader" | "writer") {
        return Err(io::Error::other("invalid storage session authority"));
    }
    SigSet::empty().thread_set_mask()?;
    let socket = io::stdout().as_fd().try_clone_to_owned()?;
    unistd::dup2_stdin(&socket)?;
    // The backing volume retains nodev. This one device is visible only in
    // the session's private namespace, which disappears with the process.
    nix::sched::unshare(nix::sched::CloneFlags::CLONE_NEWNS)?;
    nix::mount::mount(
        None::<&str>,
        "/",
        None::<&str>,
        nix::mount::MsFlags::MS_REC | nix::mount::MsFlags::MS_PRIVATE,
        None::<&str>,
    )?;
    nix::mount::mount(
        Some("/dev/null"),
        &Path::new(&args[2]).join("dev/null"),
        None::<&str>,
        nix::mount::MsFlags::MS_BIND,
        None::<&str>,
    )?;
    unistd::chroot(Path::new(&args[2]))?;
    unistd::chdir("/data")?;
    unistd::setgroups(&[])?;
    unistd::setgid(Gid::from_raw(uid))?;
    unistd::setuid(Uid::from_raw(uid))?;
    // Linux clears the parent-death signal when credentials change.
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    if unistd::getppid().as_raw() as u32 != parent {
        return Err(io::Error::other(
            "storage session owner ended during privilege drop",
        ));
    }
    nix::sys::resource::setrlimit(nix::sys::resource::Resource::RLIMIT_NOFILE, 64, 64)?;
    let mut command = Command::new("/bin/sftp-server");
    command.args(["-e", "-d", "/data", "-u", "0077"]);
    if args[4] == "reader" {
        command.arg("-R");
    }
    Err(command.env_clear().exec())
}

fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.get(1).is_some_and(|value| value == "--help") {
        println!("cell-workspace serve [ROOT DEVICE SFTP-SERVER]");
        return Ok(());
    }
    let attempt = guest_attempt()?;
    if unistd::getpid() == Pid::from_raw(1) || !unistd::geteuid().is_root() {
        return Err(io::Error::other(
            "workspace service must run as a root application inside its guest",
        ));
    }
    match args.get(1).map(String::as_str) {
        Some("session") if args.len() == 6 => session(&args),
        Some("serve") if args.len() == 2 => service::Service::open(
            Path::new("/storage"),
            Path::new("/dev/vdd"),
            Path::new("/bin/sftp-server"),
            attempt,
        )?
        .run(),
        Some("serve") if args.len() == 5 => service::Service::open(
            Path::new(&args[2]),
            Path::new(&args[3]),
            Path::new(&args[4]),
            attempt,
        )?
        .run(),
        _ => Err(io::Error::other(
            "usage: cell-workspace serve [ROOT DEVICE SFTP-SERVER]",
        )),
    }
}
