use super::*;
use crate::logs::{LOG_CAPACITY, RetainedLog};

#[test]
fn termination_inspection_failure_does_not_certify_a_live_process_dead() -> io::Result<()> {
    const CHILD: &str = "CELL_TEST_TERMINATION_FD_LIMIT";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "host::tests::termination_inspection_failure_does_not_certify_a_live_process_dead",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()?;
        assert!(output.status.success(), "{output:?}");
        return Ok(());
    }
    // Only this isolated test process lowers its descriptor limit.
    let mut child = std::process::Command::new("sleep").arg("60").spawn()?;
    let result = (|| -> io::Result<()> {
        let identity = process_identity(child.id())?;
        let previous = rustix::process::getrlimit(rustix::process::Resource::Nofile);
        rustix::process::setrlimit(
            rustix::process::Resource::Nofile,
            rustix::process::Rlimit {
                current: Some(64),
                ..previous
            },
        )?;
        let mut descriptors = Vec::new();
        loop {
            match File::open("/dev/null") {
                Ok(fd) => descriptors.push(fd),
                Err(error)
                    if error.raw_os_error() == Some(rustix::io::Errno::MFILE.raw_os_error()) =>
                {
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        // pidfd_open takes the last free slot. Inspecting /proc must fail
        // with EMFILE, rather than report death or return success.
        drop(descriptors.pop());
        let termination = terminate_process(&identity);
        drop(descriptors);
        rustix::process::setrlimit(rustix::process::Resource::Nofile, previous)?;
        if termination.err().and_then(|error| error.raw_os_error())
            != Some(rustix::io::Errno::MFILE.raw_os_error())
            || !process_is_live(&identity)?
        {
            return Err(io::Error::other(
                "inspection failure was not propagated for the live child",
            ));
        }
        Ok(())
    })();
    child.kill()?;
    child.wait()?;
    result
}

#[test]
fn full_unix_socket_backlog_cannot_block_guest_rpc_setup() -> io::Result<()> {
    let temporary = tempfile::tempdir()?;
    let path = temporary.path().join("blocked.sock");
    let address = socket2::SockAddr::unix(&path)?;
    let listener = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
    listener.bind(&address)?;
    listener.listen(1)?;
    let mut connections = Vec::new();
    let mut full = false;
    for _ in 0..16 {
        let connection = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
        connection.set_nonblocking(true)?;
        match connection.connect(&address) {
            Ok(()) => connections.push(connection),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                full = true;
                break;
            }
            Err(error) => return Err(error),
        }
    }
    assert!(full, "test did not fill the listener backlog");
    let started = Instant::now();
    assert!(
        guest_request_timeout(
            &path,
            AttemptId::new(),
            "status",
            GuestAction::Status,
            Duration::from_millis(80)
        )
        .is_err()
    );
    assert!(started.elapsed() < Duration::from_millis(500));
    drop((listener, connections));
    Ok(())
}

#[test]
fn retained_log_bounds_memory_and_reports_lost_history() -> io::Result<()> {
    let mut log = RetainedLog::default();
    log.append(0, &vec![1; LOG_CAPACITY + 7])?;
    assert_eq!(
        (log.start, log.end, log.bytes.len()),
        (7, LOG_CAPACITY as u64 + 7, LOG_CAPACITY)
    );
    assert!(matches!(
        log.chunk(0),
        GuestResult::Logs {
            offset: 7,
            truncated: true,
            ..
        }
    ));
    log.append(log.end + 100, b"gap")?;
    assert_eq!(log.bytes, b"gap");
    assert!(log.append(0, b"stale").is_err());
    Ok(())
}

#[test]
fn partial_progress_does_not_extend_a_guest_operation_deadline() -> io::Result<()> {
    let (stream, mut peer) = UnixStream::pair()?;
    let writer = std::thread::spawn(move || {
        for _ in 0..10 {
            if peer.write_all(&[1]).is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(30));
        }
    });
    let started = Instant::now();
    let mut stream = DeadlineStream {
        stream,
        deadline: started + Duration::from_millis(80),
    };
    assert!(stream.read_exact(&mut [0; 10]).is_err());
    assert!(started.elapsed() < Duration::from_millis(250));
    drop(stream);
    writer
        .join()
        .map_err(|_| io::Error::other("peer writer panicked"))?;
    Ok(())
}
