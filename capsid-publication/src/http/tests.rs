use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::{Shutdown, TcpStream},
    os::unix::net::{UnixListener, UnixStream},
    slice,
    sync::mpsc,
    thread::{self, JoinHandle},
    time::Instant,
};

use capsid_core::{testing::Result, thread::JoinExt as _};
use capsid_host::testing::free_address;
use capsid_model::{RevisionId, publication::Split};
use capsid_relay::StopFlag;
use capsid_runtime::Channel;

use super::*;
use crate::{
    routing::{Backends, Upstream},
    testing,
};

const HOLD: Admission = Admission {
    generation: 1,
    hold: true,
    full: false,
};

fn refused(failure: Failure) -> io::Error {
    io::Error::other(failure.as_str())
}

struct TestGuest {
    stream: UnixStream,
    stop: StopFlag,
    relay: Option<JoinHandle<io::Result<()>>>,
}

impl TestGuest {
    fn accept(listener: UnixListener, attempt: AttemptId) -> io::Result<Self> {
        let (mut socket, _) = listener.accept()?;
        socket.set_read_timeout(Some(Duration::from_secs(3)))?;
        socket.set_write_timeout(Some(Duration::from_secs(3)))?;
        let request = testing::accept_forwarding(&mut socket)?;
        assert_eq!(request.attempt, attempt);
        capsid_protocol::write_frame(&mut socket, &forwarding::Response::new(attempt, true))?;
        let (upstream, stream) = UnixStream::pair()?;
        stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        stream.set_write_timeout(Some(Duration::from_secs(3)))?;
        let stop = StopFlag::default();
        let cancel = stop.clone();
        let relay =
            thread::spawn(move || capsid_relay::relay(upstream.into(), socket.into(), cancel));
        Ok(Self {
            stream,
            stop,
            relay: Some(relay),
        })
    }
}

impl Read for TestGuest {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.stream.read(bytes)
    }
}

impl Write for TestGuest {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.stream.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl Drop for TestGuest {
    fn drop(&mut self) {
        let _ = self.stream.shutdown(Shutdown::Write);
        if let Some(relay) = self.relay.take() {
            let deadline = Instant::now() + Duration::from_secs(3);
            while !relay.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(5));
            }
            self.stop.stop();
            let _ = relay.join();
        }
    }
}

#[test]
fn test_http_complete_response_is_preserved_when_the_upstream_closes_immediately() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("guest.sock");
    let guest = UnixListener::bind(&path)?;
    let binding = binding()?;
    let attempt = AttemptId::new();
    let routing = Routing::new(Backends::create(
        vec![Endpoint {
            upstream: Upstream::Guest(Channel::Vsock { socket: path }),
            attempt,
            revision: None,
            ports: vec![binding.clone()],
        }],
        None,
    )?);
    let ports = HttpPorts::bind(slice::from_ref(&binding), &Http::default(), routing)?;
    ports.admit(&HOLD);
    let backend = thread::spawn(move || -> io::Result<()> {
        let mut reader = BufReader::new(TestGuest::accept(guest, attempt)?);
        headers(&mut reader)?;
        reader.get_mut().write_all(
            b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nclosed",
        )?;
        Ok(())
    });
    let mut stream = client(&binding)?;
    stream.write_all(b"GET / HTTP/1.1\r\nHost: local\r\n\r\n")?;
    let mut reader = BufReader::new(stream);
    assert!(headers(&mut reader)?.starts_with("HTTP/1.1 200"));
    let mut bytes = [0; 6];
    reader.read_exact(&mut bytes)?;
    assert_eq!(&bytes, b"closed");
    until(|| Ok(ports.snapshot().active.is_empty()))?;
    backend.join_named("backend thread")??;
    Ok(())
}

#[test]
fn test_http_preserves_chunked_request_and_response_trailers() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("guest.sock");
    let guest = UnixListener::bind(&path)?;
    let binding = binding()?;
    let attempt = AttemptId::new();
    let routing = Routing::new(Backends::create(
        vec![Endpoint {
            upstream: Upstream::Guest(Channel::Vsock { socket: path }),
            attempt,
            revision: None,
            ports: vec![binding.clone()],
        }],
        None,
    )?);
    let ports = HttpPorts::bind(slice::from_ref(&binding), &Http::default(), routing)?;
    ports.admit(&HOLD);
    let backend = thread::spawn(move || -> io::Result<()> {
        let mut reader = BufReader::new(TestGuest::accept(guest, attempt)?);
        let head = headers(&mut reader)?.to_lowercase();
        assert!(head.contains("transfer-encoding: chunked"));
        assert!(head.contains("trailer: x-checksum"));
        let mut payload = Vec::new();
        loop {
            let mut length = String::new();
            reader.read_line(&mut length)?;
            let length = usize::from_str_radix(length.trim(), 16).map_err(io::Error::other)?;
            if length == 0 {
                break;
            }
            let mut bytes = vec![0; length + 2];
            reader.read_exact(&mut bytes)?;
            payload.extend_from_slice(&bytes[..length]);
        }
        assert_eq!(payload, b"abc");
        assert_eq!(
            headers(&mut reader)?.to_lowercase(),
            "x-checksum: verified\r\n\r\n"
        );
        reader.get_mut().write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: X-Result\r\n\r\n3\r\nyes\r\n0\r\nX-Result: verified\r\n\r\n")?;
        Ok(())
    });
    let mut stream = client(&binding)?;
    stream.write_all(b"POST / HTTP/1.1\r\nHost: local\r\nConnection: close\r\nTE: trailers\r\nTransfer-Encoding: chunked\r\nTrailer: X-Checksum\r\n\r\n3\r\nabc\r\n0\r\nX-Checksum: verified\r\n\r\n")?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.to_lowercase().contains("x-result: verified\r\n"),
        "{response}"
    );
    backend.join_named("backend thread")??;
    Ok(())
}

fn binding() -> io::Result<PublishedPort> {
    format!("{}:8080", free_address()?.port())
        .parse()
        .map_err(io::Error::other)
}

fn until(mut condition: impl FnMut() -> io::Result<bool>) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(3);
    while !condition()? {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "HTTP condition was not reached",
            ));
        }
        thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

fn client(port: &PublishedPort) -> io::Result<TcpStream> {
    let stream = TcpStream::connect((port.bind_address, port.host_port.get()))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    Ok(stream)
}

fn headers(reader: &mut impl BufRead) -> io::Result<String> {
    let mut result = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        result.push_str(&line);
        if line == "\r\n" {
            return Ok(result);
        }
    }
}

#[test]
fn test_http_waiting_client_disconnect_releases_demand_and_body_reservation() -> Result {
    let binding = binding()?;
    let ports = HttpPorts::bind(
        slice::from_ref(&binding),
        &Http::default(),
        Routing::default(),
    )?;
    ports.admit(&HOLD);
    let mut stream = client(&binding)?;
    stream.write_all(b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 5\r\n\r\nabcde")?;
    until(|| Ok(ports.snapshot().waiting == 1))?;
    assert_eq!(
        ports.shared.bodies.available_permits(),
        Http::default().buffer_bytes as usize - 5
    );
    drop(stream);
    until(|| Ok(ports.snapshot().waiting == 0))?;
    assert_eq!(
        ports.shared.bodies.available_permits(),
        Http::default().buffer_bytes as usize
    );
    Ok(())
}

#[test]
fn test_http_response_admission_survives_withdrawal_until_the_stream_ends() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("guest.sock");
    let guest = UnixListener::bind(&path)?;
    let binding = binding()?;
    let attempt = AttemptId::new();
    let routing = Routing::new(Backends::create(
        vec![Endpoint {
            upstream: Upstream::Guest(Channel::Vsock { socket: path }),
            attempt,
            revision: None,
            ports: vec![binding.clone()],
        }],
        None,
    )?);
    let ports = HttpPorts::bind(slice::from_ref(&binding), &Http::default(), routing.clone())?;
    ports.admit(&HOLD);
    let (finish, finished) = mpsc::channel();
    let backend = thread::spawn(move || -> io::Result<()> {
        let mut reader = BufReader::new(TestGuest::accept(guest, attempt)?);
        assert!(headers(&mut reader)?.starts_with("GET /stream HTTP/1.1"));
        reader
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nabc")?;
        finished
            .recv_timeout(Duration::from_secs(3))
            .map_err(io::Error::other)?;
        reader.get_mut().write_all(b"def")?;
        Ok(())
    });
    let mut stream = client(&binding)?;
    stream.write_all(b"GET /stream HTTP/1.1\r\nHost: local\r\n\r\n")?;
    let mut reader = BufReader::new(stream);
    assert!(headers(&mut reader)?.starts_with("HTTP/1.1 200"));
    let mut bytes = [0; 3];
    reader.read_exact(&mut bytes)?;
    assert_eq!(&bytes, b"abc");
    routing.clear();
    assert_eq!(ports.snapshot().active.get(&attempt), Some(&1));
    finish.send(()).map_err(io::Error::other)?;
    reader.read_exact(&mut bytes)?;
    assert_eq!(&bytes, b"def");
    until(|| Ok(ports.snapshot().active.is_empty()))?;
    // Keep-alive remains connected after the response and no longer counts as load.
    assert_eq!(ports.snapshot().waiting, 0);
    backend.join_named("backend thread")??;
    Ok(())
}

#[test]
fn test_http_dispatch_queues_at_the_guest_forwarding_limit_until_another_target_is_ready() -> Result
{
    let binding = binding()?;
    let first = Endpoint {
        upstream: Upstream::Guest(Channel::Vsock {
            socket: "unused".into(),
        }),
        attempt: AttemptId::new(),
        revision: None,
        ports: vec![binding.clone()],
    };
    let second = Endpoint {
        attempt: AttemptId::new(),
        ..first.clone()
    };
    let routing = Routing::new(Backends::create(vec![first.clone()], None)?);
    let limits = Http {
        body_bytes: 1,
        buffer_bytes: 1024,
        max_active: 1024,
        ..Http::default()
    };
    let ports = HttpPorts::bind(slice::from_ref(&binding), &limits, routing.clone())?;
    ports.admit(&HOLD);
    let mut leases = Vec::new();
    let mut cursor = 0;
    for _ in 0..forwarding::MAX_CONNECTIONS {
        let mut lease = ports.shared.admit(1).map_err(refused)?;
        assert_eq!(
            lease
                .select(&binding, &mut cursor)
                .map_err(refused)?
                .map(|(target, _)| target.attempt),
            Some(first.attempt)
        );
        leases.push(lease);
    }
    let mut waiting = ports.shared.admit(1).map_err(refused)?;
    assert!(
        waiting
            .select(&binding, &mut cursor)
            .map_err(refused)?
            .is_none()
    );
    assert_eq!(ports.snapshot().waiting, 1);
    routing.replace(Backends::create(vec![first, second.clone()], None)?);
    assert_eq!(
        waiting
            .select(&binding, &mut cursor)
            .map_err(refused)?
            .map(|(target, _)| target.attempt),
        Some(second.attempt)
    );
    drop(waiting);
    drop(leases);
    assert!(ports.snapshot().active.is_empty());
    assert_eq!(ports.snapshot().waiting, 0);
    Ok(())
}

#[test]
fn test_http_dispatch_falls_through_from_a_busy_canary_to_the_other_revision() -> Result {
    let binding = binding()?;
    let split = Split {
        revision: RevisionId::new(),
        percent: 99,
    };
    let canary = Endpoint {
        upstream: Upstream::Guest(Channel::Vsock {
            socket: "unused".into(),
        }),
        attempt: AttemptId::new(),
        revision: Some(split.revision),
        ports: vec![binding.clone()],
    };
    let other = Endpoint {
        attempt: AttemptId::new(),
        revision: Some(RevisionId::new()),
        ..canary.clone()
    };
    let routing = Routing::new(Backends::create(
        vec![other.clone(), canary.clone()],
        Some(split),
    )?);
    let limits = Http {
        body_bytes: 1,
        buffer_bytes: 1024,
        max_active: 1024,
        ..Http::default()
    };
    let ports = HttpPorts::bind(slice::from_ref(&binding), &limits, routing)?;
    ports.admit(&HOLD);
    // At 99 percent, every pick but the first of each hundred tries the
    // canary first.
    #[expect(
        clippy::collection_is_never_read,
        reason = "the leases hold their connection slots until the test ends"
    )]
    let mut leases = Vec::new();
    for _ in 0..forwarding::MAX_CONNECTIONS {
        let mut cursor = 1;
        let mut lease = ports.shared.admit(1).map_err(refused)?;
        assert_eq!(
            lease
                .select(&binding, &mut cursor)
                .map_err(refused)?
                .map(|(target, _)| target.attempt),
            Some(canary.attempt)
        );
        leases.push(lease);
    }
    let mut cursor = 1;
    let mut busy = ports.shared.admit(1).map_err(refused)?;
    assert_eq!(
        busy.select(&binding, &mut cursor)
            .map_err(refused)?
            .map(|(target, _)| target.attempt),
        Some(other.attempt)
    );
    Ok(())
}

#[test]
fn test_http_response_deadline_releases_a_slow_downstream_without_waiting_for_reads() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("guest.sock");
    let guest = UnixListener::bind(&path)?;
    let binding = binding()?;
    let attempt = AttemptId::new();
    let routing = Routing::new(Backends::create(
        vec![Endpoint {
            upstream: Upstream::Guest(Channel::Vsock { socket: path }),
            attempt,
            revision: None,
            ports: vec![binding.clone()],
        }],
        None,
    )?);
    let limits = Http {
        response_timeout_ms: 200,
        ..Http::default()
    };
    let ports = HttpPorts::bind(slice::from_ref(&binding), &limits, routing)?;
    ports.admit(&HOLD);
    let backend = thread::spawn(move || -> io::Result<()> {
        let mut reader = BufReader::new(TestGuest::accept(guest, attempt)?);
        headers(&mut reader)?;
        reader
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 67108864\r\n\r\n")?;
        for _ in 0..4096 {
            match reader.get_mut().write_all(&[b'x'; 16384]) {
                Ok(()) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                    ) =>
                {
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::other(
            "slow downstream unexpectedly consumed the entire response",
        ))
    });
    let mut stream = client(&binding)?;
    socket2::SockRef::from(&stream).set_recv_buffer_size(1024)?;
    stream.write_all(b"GET /large HTTP/1.1\r\nHost: local\r\n\r\n")?;
    until(|| Ok(ports.snapshot().active.get(&attempt) == Some(&1)))?;
    until(|| Ok(ports.snapshot().active.is_empty()))?;
    assert!(
        ports
            .snapshot()
            .failures
            .iter()
            .any(|(failure, count)| failure.as_str().contains("deadline")
                || *failure == Failure::ResponseTimeout && *count > 0)
    );
    backend.join_named("backend thread")??;
    Ok(())
}

#[test]
fn test_http_upgrade_carries_bytes_both_ways_and_counts_until_it_ends() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("guest.sock");
    let guest = UnixListener::bind(&path)?;
    let binding = binding()?;
    let attempt = AttemptId::new();
    let routing = Routing::new(Backends::create(
        vec![Endpoint {
            upstream: Upstream::Guest(Channel::Vsock { socket: path }),
            attempt,
            revision: None,
            ports: vec![binding.clone()],
        }],
        None,
    )?);
    let ports = HttpPorts::bind(slice::from_ref(&binding), &Http::default(), routing)?;
    ports.admit(&HOLD);
    let backend = thread::spawn(move || -> io::Result<()> {
        let mut reader = BufReader::new(TestGuest::accept(guest, attempt)?);
        let head = headers(&mut reader)?.to_lowercase();
        assert!(head.contains("connection: upgrade\r\n"), "{head}");
        assert!(head.contains("upgrade: websocket\r\n"), "{head}");
        assert!(head.contains("sec-websocket-key: key\r\n"), "{head}");
        reader.get_mut().write_all(
            b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: yes\r\n\r\nhello",
        )?;
        let mut bytes = [0; 4];
        reader.read_exact(&mut bytes)?;
        assert_eq!(&bytes, b"ping");
        reader.get_mut().write_all(b"pong")
    });
    let mut stream = client(&binding)?;
    stream.write_all(b"GET /socket HTTP/1.1\r\nHost: local\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: key\r\n\r\n")?;
    let mut reader = BufReader::new(stream);
    let head = headers(&mut reader)?.to_lowercase();
    assert!(head.starts_with("http/1.1 101"), "{head}");
    assert!(head.contains("upgrade: websocket\r\n"), "{head}");
    assert!(head.contains("sec-websocket-accept: yes\r\n"), "{head}");
    let mut bytes = [0; 5];
    reader.read_exact(&mut bytes)?;
    assert_eq!(&bytes, b"hello");
    assert_eq!(ports.snapshot().active.get(&attempt), Some(&1));
    assert_eq!(
        ports.shared.bodies.available_permits(),
        Http::default().buffer_bytes as usize
    );
    reader.get_mut().write_all(b"ping")?;
    let mut bytes = [0; 4];
    reader.read_exact(&mut bytes)?;
    assert_eq!(&bytes, b"pong");
    drop(reader);
    until(|| Ok(ports.snapshot().active.is_empty()))?;
    backend.join_named("backend thread")??;
    Ok(())
}

#[test]
fn test_http_request_is_turned_away_at_once_when_no_worker_has_room() -> Result {
    let binding = binding()?;
    let ports = HttpPorts::bind(
        slice::from_ref(&binding),
        &Http::default(),
        Routing::default(),
    )?;
    ports.admit(&Admission { full: true, ..HOLD });
    let mut stream = client(&binding)?;
    stream.write_all(b"GET / HTTP/1.1\r\nHost: local\r\n\r\n")?;
    let head = headers(&mut BufReader::new(stream))?.to_lowercase();
    assert!(head.starts_with("http/1.1 503"), "{head}");
    assert!(head.contains("retry-after: "), "{head}");
    assert_eq!(ports.snapshot().failures.get(&Failure::NoRoom), Some(&1));
    Ok(())
}
