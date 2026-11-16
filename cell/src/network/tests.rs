use std::{
    io::{Read, Write},
    net::{Ipv4Addr, Shutdown, TcpStream},
    os::unix::net::{UnixListener, UnixStream},
    sync::mpsc,
    time::Instant,
};

use super::*;
use crate::runtime::Channel;

fn endpoint(attempt: AttemptId, ports: Vec<PublishedPort>) -> Endpoint {
    Endpoint {
        destination: Destination::Local(Channel::Vsock {
            socket: "/unused-vsock.sock".into(),
        }),
        attempt,
        ports,
    }
}

#[test]
fn test_round_robin_is_independent_per_binding_and_excludes_unmapped_targets() -> io::Result<()> {
    let first: PublishedPort = "18080:80".parse().map_err(io::Error::other)?;
    let second: PublishedPort = "18081:81".parse().map_err(io::Error::other)?;
    let ids = [AttemptId::new(), AttemptId::new(), AttemptId::new()];
    let backends = Backends::create(vec![
        endpoint(ids[0], vec![first.clone(), second.clone()]),
        endpoint(
            ids[1],
            vec![
                "18080:8080".parse().map_err(io::Error::other)?,
                second.clone(),
            ],
        ),
        endpoint(ids[2], vec![second.clone()]),
    ])?;
    let (mut a, mut b) = (0, 0);
    for n in 0..12 {
        let (selected, port) = backends
            .select(&first, &mut a)
            .ok_or_else(|| io::Error::other("missing first binding"))?;
        assert_eq!(selected.attempt, ids[n % 2]);
        assert_eq!(port.get(), if n % 2 == 0 { 80 } else { 8080 });
        assert_eq!(
            backends
                .select(&second, &mut b)
                .map(|(target, _)| target.attempt),
            Some(ids[n % 3])
        );
    }
    let absent: PublishedPort = "18082:82".parse().map_err(io::Error::other)?;
    let previous = a;
    assert!(backends.select(&absent, &mut a).is_none());
    assert_eq!(a, previous);
    Ok(())
}

#[test]
fn test_duplicate_attempts_and_unbounded_target_sets_are_rejected() -> io::Result<()> {
    let port: PublishedPort = "18080:80".parse().map_err(io::Error::other)?;
    let id = AttemptId::new();
    assert!(
        Backends::create(vec![
            endpoint(id, vec![port.clone()]),
            endpoint(id, vec![port.clone()])
        ])
        .is_err()
    );
    assert!(
        Backends::create(
            (0..=MAX_ROUTED_ATTEMPTS)
                .map(|_| endpoint(AttemptId::new(), vec![port.clone()]))
                .collect()
        )
        .is_err()
    );
    assert!(Backends::default().select(&port, &mut 0).is_none());
    Ok(())
}

fn publications() -> io::Result<Publications> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let port = PublishedPort {
        bind_address: Ipv4Addr::LOCALHOST,
        host_port: listener
            .local_addr()?
            .port()
            .try_into()
            .map_err(io::Error::other)?,
        guest_port: 80.try_into().map_err(io::Error::other)?,
    };
    Ok(Publications {
        listeners: Arc::new(vec![(listener, port)]),
        activity: Arc::new(Mutex::new(BTreeMap::new())),
        stop: Arc::new(AtomicBool::new(false)),
        worker: None,
    })
}

// The router tests real TCP and Unix sockets plus the forwarding codec.
// This controlled vsock peer is not a guest VM or a replica controller.
struct Guest {
    endpoint: Endpoint,
    received: mpsc::Receiver<Request>,
    release: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<io::Result<()>>>,
}

impl Guest {
    fn create(
        root: &std::path::Path,
        marker: &'static [u8],
        binding: PublishedPort,
        paused: bool,
    ) -> io::Result<Self> {
        let attempt = AttemptId::new();
        let socket = root.join(format!("{attempt}.sock"));
        let listener = UnixListener::bind(&socket)?;
        listener.set_nonblocking(true)?;
        let (sender, received) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(!paused));
        let (stopped, gate) = (Arc::clone(&stop), Arc::clone(&release));
        let worker = thread::spawn(move || {
            let mut connections = Connections::default();
            while !stopped.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let (sender, gate) = (sender.clone(), Arc::clone(&gate));
                        connections.spawn(move |stop| {
                            let mut wire = forwarding::Handshake::new(
                                std::os::fd::OwnedFd::from(stream).into(),
                            );
                            let mut line = Vec::new();
                            while line.last() != Some(&b'\n') {
                                let mut byte = [0];
                                wire.read_exact(&mut byte)?;
                                line.push(byte[0]);
                            }
                            if line != format!("CONNECT {}\n", forwarding::PORT).as_bytes() {
                                return Err(io::Error::other("unexpected vsock request"));
                            }
                            wire.write_all(b"OK 1026\n")?;
                            let request: Request = read_frame(&mut wire)?;
                            let accepted = request.attempt == attempt.to_string()
                                && request.port == binding.guest_port;
                            sender.send(request).map_err(io::Error::other)?;
                            while !gate.load(Ordering::Acquire) && !stop.load(Ordering::Acquire) {
                                thread::sleep(Duration::from_millis(1));
                            }
                            write_frame(
                                &mut wire,
                                &Response {
                                    version: forwarding::VERSION,
                                    attempt: attempt.to_string(),
                                    accepted,
                                },
                            )?;
                            let (mut application, raw) = UnixStream::pair()?;
                            let app = thread::spawn(move || -> io::Result<()> {
                                let mut request = Vec::new();
                                application.read_to_end(&mut request)?;
                                application.write_all(marker)?;
                                application.write_all(&request)?;
                                application.shutdown(Shutdown::Write)
                            });
                            let result = forwarding::relay(
                                std::os::fd::OwnedFd::from(raw).into(),
                                wire.into_socket(),
                                stop,
                            );
                            let returned = app
                                .join()
                                .map_err(|_| io::Error::other("test application panicked"))?;
                            result.and(returned)
                        })?;
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1))
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        });
        Ok(Self {
            endpoint: Endpoint {
                destination: Destination::Local(Channel::Vsock { socket }),
                attempt,
                ports: vec![binding],
            },
            received,
            release,
            stop,
            worker: Some(worker),
        })
    }
}

impl Drop for Guest {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.release.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn connect(publication: &Publications) -> io::Result<TcpStream> {
    let stream = TcpStream::connect(publication.listeners[0].0.local_addr()?)?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    Ok(stream)
}

fn exchange(publication: &Publications, bytes: &[u8]) -> io::Result<Vec<u8>> {
    let mut stream = connect(publication)?;
    stream.write_all(bytes)?;
    stream.shutdown(Shutdown::Write)?;
    let mut returned = Vec::new();
    stream.read_to_end(&mut returned)?;
    Ok(returned)
}

#[test]
fn test_actual_listener_distributes_connections_and_keeps_withdrawn_attempt_streams()
-> io::Result<()> {
    let root = tempfile::tempdir()?;
    let mut publication = publications()?;
    let binding = publication.listeners[0].1.clone();
    let a = Guest::create(root.path(), b"a:", binding.clone(), false)?;
    let b = Guest::create(root.path(), b"b:", binding, false)?;
    let routing = Arc::new(RwLock::new(Backends::create(vec![
        a.endpoint.clone(),
        b.endpoint.clone(),
    ])?));
    publication.start_routed(Arc::clone(&routing))?;
    for n in 0..8 {
        assert_eq!(
            exchange(&publication, b"request")?,
            if n % 2 == 0 {
                b"a:request"
            } else {
                b"b:request"
            }
        );
        let receiver = if n % 2 == 0 { &a.received } else { &b.received };
        receiver
            .recv_timeout(Duration::from_secs(2))
            .map_err(io::Error::other)?;
    }
    let mut held = connect(&publication)?;
    held.write_all(b"held")?;
    a.received
        .recv_timeout(Duration::from_secs(2))
        .map_err(io::Error::other)?;
    // Earlier completed relays may still be exchanging their final receipt.
    let deadline = Instant::now() + Duration::from_secs(2);
    while publication.connections()?.get(&a.endpoint.attempt) != Some(&1) {
        if Instant::now() > deadline {
            return Err(io::Error::other("held connection was not counted"));
        }
        thread::sleep(Duration::from_millis(1));
    }
    *routing
        .write()
        .map_err(|_| io::Error::other("poisoned routes"))? =
        Backends::create(vec![b.endpoint.clone()])?;
    assert_eq!(exchange(&publication, b"new")?, b"b:new");
    held.shutdown(Shutdown::Write)?;
    let mut returned = Vec::new();
    held.read_to_end(&mut returned)?;
    assert_eq!(returned, b"a:held");
    let payload = vec![7; 256 * 1024];
    let returned = exchange(&publication, &payload)?;
    assert_eq!(&returned[..2], b"b:");
    assert_eq!(&returned[2..], payload);
    Ok(())
}

#[test]
fn test_route_withdrawal_fences_an_already_captured_handshake() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let mut publication = publications()?;
    let guest = Guest::create(
        root.path(),
        b"old:",
        publication.listeners[0].1.clone(),
        true,
    )?;
    let routing = Arc::new(RwLock::new(Backends::create(vec![guest.endpoint.clone()])?));
    publication.start_routed(Arc::clone(&routing))?;
    let mut captured = connect(&publication)?;
    captured.write_all(b"request")?;
    guest
        .received
        .recv_timeout(Duration::from_secs(2))
        .map_err(io::Error::other)?;
    *routing
        .write()
        .map_err(|_| io::Error::other("poisoned routes"))? = Backends::default();
    assert_eq!(
        publication.connections()?.get(&guest.endpoint.attempt),
        Some(&1)
    );
    let mut rejected = connect(&publication)?;
    let mut byte = [0];
    assert_eq!(rejected.read(&mut byte)?, 0);
    guest.release.store(true, Ordering::Release);
    captured.shutdown(Shutdown::Write)?;
    let mut response = Vec::new();
    captured.read_to_end(&mut response)?;
    assert_eq!(response, b"old:request");
    Ok(())
}

#[test]
fn test_a_failed_selected_backend_never_replays_the_connection_on_another_target() -> io::Result<()>
{
    let root = tempfile::tempdir()?;
    let mut publication = publications()?;
    let binding = publication.listeners[0].1.clone();
    let mut unavailable = endpoint(AttemptId::new(), vec![binding.clone()]);
    unavailable.destination = Destination::Local(Channel::Vsock {
        socket: root.path().join("missing.sock"),
    });
    let healthy = Guest::create(root.path(), b"healthy:", binding, false)?;
    let routing = Arc::new(RwLock::new(Backends::create(vec![
        unavailable,
        healthy.endpoint.clone(),
    ])?));
    publication.start_routed(routing)?;
    match exchange(&publication, b"do-not-replay") {
        Ok(bytes) => assert!(bytes.is_empty()),
        Err(error) => assert!(matches!(
            error.kind(),
            io::ErrorKind::ConnectionReset
                | io::ErrorKind::BrokenPipe
                | io::ErrorKind::UnexpectedEof
        )),
    }
    assert!(matches!(
        healthy.received.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    assert_eq!(
        exchange(&publication, b"new-connection")?,
        b"healthy:new-connection"
    );
    Ok(())
}

#[test]
fn test_draining_counts_include_handshakes_and_release_independent_attempts()
-> Result<(), Box<dyn std::error::Error>> {
    let counts = Arc::new(Mutex::new(BTreeMap::new()));
    let old = AttemptId::new();
    let new = AttemptId::new();
    let first = ConnectionCount::create(Arc::clone(&counts), old)?;
    let second = ConnectionCount::create(Arc::clone(&counts), old)?;
    let replacement = ConnectionCount::create(Arc::clone(&counts), new)?;
    assert_eq!(
        counts.lock().map_err(|_| "poisoned counts")?.get(&old),
        Some(&2)
    );
    drop(first);
    assert_eq!(
        counts.lock().map_err(|_| "poisoned counts")?.get(&old),
        Some(&1)
    );
    drop(second);
    assert!(
        !counts
            .lock()
            .map_err(|_| "poisoned counts")?
            .contains_key(&old)
    );
    assert_eq!(
        counts.lock().map_err(|_| "poisoned counts")?.get(&new),
        Some(&1)
    );
    drop(replacement);
    assert!(counts.lock().map_err(|_| "poisoned counts")?.is_empty());
    Ok(())
}
