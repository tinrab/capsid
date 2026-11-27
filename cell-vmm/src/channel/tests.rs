use std::{
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    thread,
    time::{Duration, Instant},
};

use cell_model::AttemptId;
use cell_protocol::GuestAction;
use socket2::{Domain, SockAddr, Socket, Type};

use super::{Channel, DeadlineStream};
use crate::testing::Result;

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
    writer
        .join()
        .map_err(|_| io::Error::other("peer writer panicked"))?;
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
