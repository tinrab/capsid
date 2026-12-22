use std::{
    fs,
    io::{self, Read, Write},
    os::unix::{
        fs::symlink,
        net::{UnixListener, UnixStream},
    },
    path::Path,
    thread,
    time::{Duration, Instant},
};

use capsid_core::{Category, testing::Result, thread::JoinExt as _};
use capsid_model::AttemptId;
use capsid_protocol::{
    GuestAction, GuestResponse, GuestResult, VERSION, boot::guest_socket, ports, read_frame_body,
    write_frame,
};
use socket2::{Domain, SockAddr, Socket, Type};

use super::{Channel, DeadlineStream};

#[test]
fn test_partial_progress_does_not_extend_a_guest_operation_deadline() -> Result {
    let (stream, mut peer) = UnixStream::pair()?;
    let writer = thread::spawn(move || {
        for _ in 0..10 {
            if peer.write_all(&[1]).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(30));
        }
    });
    let started = Instant::now();
    let mut stream = DeadlineStream {
        stream,
        deadline: started + Duration::from_millis(80),
    };
    let error = stream
        .read_exact(&mut [0; 10])
        .err()
        .ok_or_else(|| io::Error::other("read outlived its deadline"))?;
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(started.elapsed() < Duration::from_millis(250));
    drop(stream);
    writer.join_named("peer writer")?;
    Ok(())
}

#[test]
fn test_full_unix_socket_backlog_cannot_block_guest_rpc_setup() -> Result {
    let temporary = tempfile::tempdir()?;
    let path = temporary.path().join("blocked.sock");
    let address = SockAddr::unix(&path)?;
    let listener = Socket::new(Domain::UNIX, Type::STREAM, None)?;
    listener.bind(&address)?;
    listener.listen(1)?;
    let mut connections = Vec::new();
    let mut full = false;
    for _ in 0..16 {
        let connection = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        connection.set_nonblocking(true)?;
        match connection.connect(&address) {
            Ok(()) => connections.push(connection),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                full = true;
                break;
            }
            Err(error) => return Err(error.into()),
        }
    }
    assert!(full, "test did not fill the listener backlog");
    let started = Instant::now();
    assert!(
        Channel::Vsock { socket: path }
            .request_timeout(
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
fn test_the_length_check_covers_the_longest_vmm_port_listener() {
    let fits = Channel::in_directory(Path::new(&format!("/{}", "s".repeat(89))));
    assert_eq!(fits.listener(65535).as_os_str().len(), 107);
    assert!(fits.check().is_ok());
    let over = Channel::in_directory(Path::new(&format!("/{}", "s".repeat(90))));
    let error = over.check().err().map(|error| error.to_string());
    assert!(
        error
            .as_deref()
            .is_some_and(|message| message.contains("1 bytes shorter")),
        "{error:?}"
    );
}

#[test]
fn test_a_guest_that_refuses_a_request_answers_an_error() -> Result {
    let directory = tempfile::tempdir()?;
    let listener = UnixListener::bind(guest_socket(directory.path(), ports::GUEST))?;
    let attempt = AttemptId::new();
    let guest = thread::spawn(move || -> io::Result<()> {
        let (mut stream, _) = listener.accept()?;
        read_frame_body(&mut stream)?;
        write_frame(
            &mut stream,
            &GuestResponse {
                version: VERSION,
                attempt_id: attempt,
                result: GuestResult::Error {
                    category: Category::Conflict,
                    message: "the application runs already".to_owned(),
                },
            },
        )
    });
    let error = Channel::Unix {
        directory: directory.path().to_owned(),
    }
    .request(attempt, "hello", GuestAction::Hello)
    .err()
    .ok_or("a refusal was taken for an answer")?;
    assert_eq!(error.category(), Category::Conflict);
    assert_eq!(error.to_string(), "the application runs already");
    guest.join_named("fake guest")??;
    Ok(())
}

// A guest built from another protocol version may answer in a shape this host
// cannot parse; the host reads the version alone and names both.
#[test]
fn test_a_guest_on_another_protocol_version_is_refused_with_both_versions() -> Result {
    let directory = tempfile::tempdir()?;
    let listener = UnixListener::bind(guest_socket(directory.path(), ports::GUEST))?;
    let attempt = AttemptId::new();
    let guest = thread::spawn(move || -> io::Result<()> {
        let (mut stream, _) = listener.accept()?;
        read_frame_body(&mut stream)?;
        write_frame(
            &mut stream,
            &serde_json::json!({
                "version": VERSION + 1,
                "attempt_id": attempt,
                "result": {"kind": "from_a_later_agent"},
            }),
        )
    });
    let error = Channel::Unix {
        directory: directory.path().to_owned(),
    }
    .request(attempt, "hello", GuestAction::Hello)
    .err()
    .ok_or_else(|| io::Error::other("a guest on another version was accepted"))?
    .to_string();
    assert!(
        error.contains(&format!("guest protocol {}", VERSION + 1)),
        "{error}"
    );
    assert!(
        error.contains(&format!("this host speaks {VERSION}")),
        "{error}"
    );
    guest.join_named("fake guest")??;
    Ok(())
}

#[test]
fn test_a_link_in_the_channel_leads_nowhere() -> Result {
    let temporary = tempfile::tempdir()?;
    let directory = temporary.path().join("channel");
    fs::create_dir(&directory)?;
    let other = temporary.path().join("host.sock");
    let _listener = UnixListener::bind(&other)?;
    let socket = guest_socket(&directory, ports::GUEST);
    symlink(&other, &socket)?;
    let channel = Channel::Unix {
        directory: directory.clone(),
    };
    assert!(
        channel
            .connect(ports::GUEST, Duration::from_secs(1))
            .is_err()
    );

    fs::remove_file(&socket)?;
    let _guest = UnixListener::bind(&socket)?;
    channel.connect(ports::GUEST, Duration::from_secs(1))?;
    Ok(())
}
