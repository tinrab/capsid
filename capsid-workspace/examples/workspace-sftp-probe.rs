use std::{
    collections::BTreeMap,
    env,
    fs::{self, File},
    io::{self, Read as _, Write as _},
    net::Shutdown,
    os::{fd::OwnedFd, unix::process::CommandExt as _},
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use capsid_protocol::ErrorReport;
use nix::{
    sys::quota::{self, Dqblk, QuotaType, QuotaValidFlags},
    unistd::{self, Gid, Uid},
};
use vsock::{VMADDR_CID_ANY, VMADDR_CID_HOST, VsockListener, VsockStream};

const READ_TIMEOUT: Duration = Duration::from_millis(100);

const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

const READY_TIMEOUT: Duration = Duration::from_secs(120);

const EXIT_TIMEOUT: Duration = Duration::from_secs(30);

const POLL_INTERVAL: Duration = Duration::from_millis(10);

const WIRE_TIMEOUT: Duration = Duration::from_secs(10);

fn mount_client(port: u32, target: &str, remote: &str, options: &str) -> io::Result<()> {
    let mut stream = VsockStream::connect_with_cid_port(VMADDR_CID_HOST, port)?;
    stream.set_read_timeout(Some(READ_TIMEOUT))?;
    stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
    let mut child = Command::new("/bin/sshfs")
        .args([
            &format!("unused:{remote}"),
            target,
            "-f",
            "-o",
            &format!(
                "passive,direct_io,dir_cache=no,attr_timeout=0,entry_timeout=0,\
                 negative_timeout=0,sshfs_sync,allow_other{options}"
            ),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut input = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("no client input"))?;
    let mut output = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("no client output"))?;
    let mut sender = stream.try_clone()?;
    let sending = thread::spawn(move || io::copy(&mut output, &mut sender));
    let deadline = Instant::now() + READY_TIMEOUT;
    let result = (|| {
        let mut buffer = [0; 8192];
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait()? {
                return if status.success() {
                    Ok(())
                } else {
                    Err(io::Error::other(status.to_string()))
                };
            }
            match stream.read(&mut buffer) {
                Ok(0) => return Err(io::Error::other("workspace transport closed")),
                Ok(length) => input.write_all(&buffer[..length])?,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "fixture mount lifetime exceeded",
        ))
    })();
    // Keep stdin open until the client is dead. Delivering EOF first lets SSHFS
    // unmount and expose an empty local directory. SIGKILL leaves the dead FUSE
    // mount in place so subsequent operations return an I/O error until detach.
    if child.try_wait()?.is_none() {
        child.kill()?;
    }

    child.wait()?;
    drop(input);
    let _ = stream.shutdown(Shutdown::Both);
    let _ = sending
        .join()
        .map_err(|_| io::Error::other("fixture transport thread panicked"))?;
    result
}

#[derive(serde::Deserialize)]
struct JournalView {
    grants: BTreeMap<String, capsid_protocol::workspace::GrantStatus>,
    sessions: BTreeMap<String, SessionView>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct SessionView {
    pid: u32,
    start_ticks: u64,
}

fn journal(path: &str) -> io::Result<JournalView> {
    let file = File::open(path)?;
    if file.metadata()?.len() > 16 * 1024 * 1024 {
        return Err(io::Error::other("workspace journal exceeds its bound"));
    }
    serde_json::from_reader(file.take(16 * 1024 * 1024 + 1)).map_err(io::Error::other)
}

fn journal_counts(path: &str) -> io::Result<()> {
    let journal = journal(path)?;
    // Keep the full journal inside the guest; exec has a bounded output window.
    let summary = serde_json::json!({
        "server_sessions": journal.sessions.len(),
        "retained_grants": journal.grants.len(),
        "active_grants": journal.grants.values().filter(|grant| grant.state == capsid_protocol::workspace::StorageGrantState::Active).count(),
    });
    println!("{summary}");
    Ok(())
}

fn open_disconnected(path: &str, ready: &str, release: &str) -> io::Result<()> {
    let mut file = File::open(path)?;
    let mut byte = [0];
    if file.read(&mut byte)? != 1 {
        return Err(io::Error::other(
            "open-handle fixture requires a nonempty file",
        ));
    }

    fs::write(ready, b"ready")?;
    let deadline = Instant::now() + EXIT_TIMEOUT;
    while !Path::new(release).try_exists()? {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "open-handle release missing",
            ));
        }

        thread::sleep(POLL_INTERVAL);
    }
    match file.read(&mut byte) {
        Err(error) if matches!(error.raw_os_error(), Some(5 | 107)) => Ok(()),
        result => Err(io::Error::other(format!(
            "expected failed open-handle I/O: {result:?}"
        ))),
    }
}

fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() == 3 && args[1] == "journal-counts" {
        return journal_counts(&args[2]);
    }

    if args.len() == 4 && args[1] == "journal-session" {
        let journal = journal(&args[2])?;
        let session = journal
            .sessions
            .get(&args[3])
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "storage session missing"))?;
        println!(
            "{}",
            serde_json::to_string(session).map_err(io::Error::other)?
        );
        return Ok(());
    }

    if args.len() == 5 && args[1] == "assert-open-disconnected" {
        return open_disconnected(&args[2], &args[3], &args[4]);
    }

    if args.len() == 4 && args[1] == "assert-data-denied" {
        let mut wire = VsockStream::connect_with_cid_port(
            VMADDR_CID_HOST,
            capsid_protocol::ports::WORKSPACE_CLIENT,
        )?;
        wire.set_read_timeout(Some(WIRE_TIMEOUT))?;
        capsid_protocol::write_frame(
            &mut wire,
            &capsid_protocol::workspace::ClientRequest {
                version: capsid_protocol::VERSION,
                attachment: args[2].parse().map_err(io::Error::other)?,
                grant: args[3].parse().map_err(io::Error::other)?,
            },
        )?;
        return match capsid_protocol::read_frame::<capsid_protocol::workspace::DataResponse>(
            &mut wire,
        ) {
            Ok(capsid_protocol::workspace::DataResponse::Connected { .. }) => {
                Err(io::Error::other("foreign workspace data was admitted"))
            }
            Ok(capsid_protocol::workspace::DataResponse::Error { .. }) => Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        };
    }

    if args.len() == 3 && args[1] == "quota-status" {
        let limit = quota::quotactl_get(QuotaType::USRQUOTA, args[2].as_str(), 65534)?;
        println!(
            "{} {}",
            limit
                .occupied_space()
                .ok_or_else(|| io::Error::other("missing quota usage"))?,
            limit
                .allocated_inodes()
                .ok_or_else(|| io::Error::other("missing inode usage"))?
        );
        return Ok(());
    }

    if args.len() == 5 && args[1] == "quota" {
        let mut limit = Dqblk::default();
        let bytes = args[3].parse::<u64>().map_err(io::Error::other)?;
        limit.set_blocks_hard_limit(bytes.div_ceil(1024));
        limit.set_inodes_hard_limit(args[4].parse().map_err(io::Error::other)?);
        quota::quotactl_set(
            QuotaType::USRQUOTA,
            args[2].as_str(),
            65534,
            &limit,
            QuotaValidFlags::QIF_LIMITS,
        )?;
        return Ok(());
    }

    if args.len() == 6 && args[1] == "mount" {
        return mount_client(
            args[2].parse().map_err(io::Error::other)?,
            &args[3],
            &args[4],
            &args[5],
        );
    }

    if args.len() == 3 && args[1] == "assert-disconnected" {
        return match fs::read(&args[2]) {
            Err(error) if matches!(error.raw_os_error(), Some(5 | 107)) => {
                println!("{}", error.report());
                Ok(())
            }
            result => Err(io::Error::other(format!(
                "expected failed FUSE I/O: {result:?}"
            ))),
        };
    }

    if args.len() == 4 && args[1] == "publish" {
        let temporary = format!("{}.tmp", args[2]);
        fs::write(&temporary, args[3].as_bytes())?;
        File::open(&temporary)?.sync_all()?;
        return fs::rename(&temporary, &args[2]);
    }

    if args.len() != 4 || !matches!(args[3].as_str(), "writer" | "reader") {
        return Err(io::Error::other("usage: probe ROOT PORT writer|reader"));
    }

    let port = args[2].parse::<u32>().map_err(io::Error::other)?;
    let listener = VsockListener::bind_with_cid_port(VMADDR_CID_ANY, port)?;
    listener.set_nonblocking(true)?;
    fs::write(
        format!("/state/workspace-server-{port}.pid"),
        std::process::id().to_string(),
    )?;
    let deadline = Instant::now() + EXIT_TIMEOUT;
    let stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "no fixture client"));
                }

                thread::sleep(POLL_INTERVAL);
            }
            Err(error) => return Err(error),
        }
    };
    drop(listener);
    let input = OwnedFd::from(stream);
    let output = input.try_clone()?;
    // This single-threaded fixture drops privileges before executing a trusted
    // static server. Only /data is writable by the resulting identity.
    unistd::chroot(Path::new(&args[1]))?;
    unistd::chdir("/data")?;
    unistd::setgroups(&[])?;
    unistd::setgid(Gid::from_raw(65534))?;
    unistd::setuid(Uid::from_raw(65534))?;
    let mut command = Command::new("/bin/sftp-server");
    command.args(["-e", "-d", "/data", "-u", "0077"]);
    if args[3] == "reader" {
        command.arg("-R");
    }

    let error = command
        .env_clear()
        .stdin(Stdio::from(input))
        .stdout(Stdio::from(output))
        .exec();
    Err(error)
}
