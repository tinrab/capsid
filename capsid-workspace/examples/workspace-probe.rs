use std::{
    collections::BTreeMap,
    env,
    fs::{self, File},
    io::{self, Read as _, Write as _},
    net::Shutdown,
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use capsid_core::{ErrorReport, thread::JoinExt as _, units::MIB};
use capsid_protocol::{
    ports,
    workspace::{ClientRequest, DataResponse, GrantStatus, StorageGrantState},
};
use vsock::{VMADDR_CID_HOST, VsockStream};

const READ_TIMEOUT: Duration = Duration::from_millis(100);

const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

const READY_TIMEOUT: Duration = Duration::from_secs(120);

const EXIT_TIMEOUT: Duration = Duration::from_secs(30);

const POLL_INTERVAL: Duration = Duration::from_millis(10);

const WIRE_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_JOURNAL_BYTES: u64 = 16 * MIB;

fn mount_client(port: u32, target: &str) -> io::Result<()> {
    let mut stream = VsockStream::connect_with_cid_port(VMADDR_CID_HOST, port)?;
    stream.set_read_timeout(Some(READ_TIMEOUT))?;
    stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
    let mut child = Command::new("/bin/sshfs")
        .args([
            "unused:/data",
            target,
            "-f",
            "-o",
            "passive,direct_io,dir_cache=no,attr_timeout=0,entry_timeout=0,\
             negative_timeout=0,sshfs_sync,allow_other",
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
    let _ = sending.join_named("fixture transport thread")?;
    result
}

// no-slop-allow: require-deny-unknown-fields -- the probe reads two of the journal's fields
#[derive(serde::Deserialize)]
struct JournalView {
    grants: BTreeMap<String, GrantStatus>,

    sessions: BTreeMap<String, SessionView>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionView {
    pid: u32,

    start_ticks: u64,
}

fn journal(path: &str) -> io::Result<JournalView> {
    let file = File::open(path)?;
    if file.metadata()?.len() > MAX_JOURNAL_BYTES {
        return Err(io::Error::other("workspace journal exceeds its bound"));
    }
    serde_json::from_reader(file.take(MAX_JOURNAL_BYTES + 1)).map_err(io::Error::other)
}

fn journal_counts(path: &str) -> io::Result<()> {
    let journal = journal(path)?;
    // Keep the full journal inside the guest; exec has a bounded output window.
    let summary = serde_json::json!({
        "server_sessions": journal.sessions.len(),
        "retained_grants": journal.grants.len(),
        "active_grants": journal.grants.values().filter(|grant| grant.state == StorageGrantState::Active).count(),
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
        let mut wire =
            VsockStream::connect_with_cid_port(VMADDR_CID_HOST, ports::WORKSPACE_CLIENT)?;
        wire.set_read_timeout(Some(WIRE_TIMEOUT))?;
        capsid_protocol::write_frame(
            &mut wire,
            &ClientRequest {
                version: capsid_protocol::VERSION,
                attachment: args[2].parse().map_err(io::Error::other)?,
                grant: args[3].parse().map_err(io::Error::other)?,
            },
        )?;
        return match capsid_protocol::read_frame::<DataResponse>(&mut wire) {
            Ok(DataResponse::Connected { .. }) => {
                Err(io::Error::other("foreign workspace data was admitted"))
            }
            Ok(DataResponse::Error { .. }) => Ok(()),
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

    if args.len() == 4 && args[1] == "mount" {
        return mount_client(args[2].parse().map_err(io::Error::other)?, &args[3]);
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

    Err(io::Error::other("unknown probe command"))
}
