use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, Shutdown, TcpStream},
    os::{
        fd::OwnedFd,
        unix::net::{UnixListener, UnixStream},
    },
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use capsid_core::{testing::Result, thread::JoinExt as _};
use capsid_model::publication::MAX_ROUTED_ATTEMPTS;
use capsid_protocol::{
    forwarding::{MAX_CONNECTIONS, Request, Response},
    write_frame,
};
use capsid_relay::{StopFlag, Streams};
use capsid_runtime::Channel;

use super::*;
use crate::testing;

fn endpoint(attempt: AttemptId, ports: Vec<PublishedPort>) -> Endpoint {
    Endpoint {
        upstream: Upstream::Guest(Channel::Vsock {
            socket: "/unused-vsock.sock".into(),
        }),
        attempt,
        revision: None,
        ports,
    }
}

fn pick<'a>(
    backends: &'a Backends,
    binding: &PublishedPort,
    cursor: &mut usize,
) -> Option<(&'a Endpoint, NonZeroU16)> {
    backends.candidates(binding, cursor).into_iter().next()
}

#[test]
fn test_round_robin_is_independent_per_binding_and_excludes_unmapped_targets() -> Result {
    let first: PublishedPort = "18080:80".parse().map_err(io::Error::other)?;
    let second: PublishedPort = "18081:81".parse().map_err(io::Error::other)?;
    let ids = [AttemptId::new(), AttemptId::new(), AttemptId::new()];
    let backends = Backends::create(
        vec![
            endpoint(ids[0], vec![first.clone(), second.clone()]),
            endpoint(
                ids[1],
                vec![
                    "18080:8080".parse().map_err(io::Error::other)?,
                    second.clone(),
                ],
            ),
            endpoint(ids[2], vec![second.clone()]),
        ],
        None,
    )?;
    let (mut a, mut b) = (0, 0);
    for n in 0..12 {
        let (selected, port) = pick(&backends, &first, &mut a)
            .ok_or_else(|| io::Error::other("missing first binding"))?;
        assert_eq!(selected.attempt, ids[n % 2]);
        assert_eq!(port.get(), if n % 2 == 0 { 80 } else { 8080 });
        assert_eq!(
            pick(&backends, &second, &mut b).map(|(target, _)| target.attempt),
            Some(ids[n % 3])
        );
    }
    let absent: PublishedPort = "18082:82".parse().map_err(io::Error::other)?;
    let previous = a;
    assert!(pick(&backends, &absent, &mut a).is_none());
    assert_eq!(a, previous);
    Ok(())
}

#[test]
fn test_duplicate_attempts_and_unbounded_target_sets_are_rejected() -> Result {
    let port: PublishedPort = "18080:80".parse().map_err(io::Error::other)?;
    let id = AttemptId::new();
    assert!(
        Backends::create(
            vec![
                endpoint(id, vec![port.clone()]),
                endpoint(id, vec![port.clone()])
            ],
            None
        )
        .is_err()
    );
    assert!(
        Backends::create(
            (0..=MAX_ROUTED_ATTEMPTS)
                .map(|_| endpoint(AttemptId::new(), vec![port.clone()]))
                .collect(),
            None
        )
        .is_err()
    );
    assert!(pick(&Backends::default(), &port, &mut 0).is_none());
    Ok(())
}

fn publications() -> io::Result<TcpPorts> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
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
    Ok(TcpPorts::from_listeners(vec![(listener, port)]))
}

// The router tests real TCP and Unix sockets plus the forwarding codec.
// This controlled vsock peer is not a guest VM or a replica controller.
struct Guest {
    endpoint: Endpoint,

    received: mpsc::Receiver<Request>,

    release: Arc<AtomicBool>,

    stop: StopFlag,

    worker: Option<JoinHandle<io::Result<()>>>,
}

impl Guest {
    fn create(
        root: &Path,
        marker: &'static [u8],
        binding: PublishedPort,
        paused: bool,
    ) -> io::Result<Self> {
        let attempt = AttemptId::new();
        let socket = root.join(format!("{attempt}.sock"));
        let listener = UnixListener::bind(&socket)?;
        listener.set_nonblocking(true)?;
        let (sender, received) = mpsc::channel();
        let stop = StopFlag::default();
        let release = Arc::new(AtomicBool::new(!paused));
        let (stopped, gate) = (stop.clone(), Arc::clone(&release));
        let worker = thread::spawn(move || {
            let mut connections = capsid_relay::Connections::default();
            let streams = Streams::new(MAX_CONNECTIONS);
            while !stopped.is_stopped() {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let (sender, gate) = (sender.clone(), Arc::clone(&gate));
                        let streams = streams.clone();
                        connections.spawn(move |stop| {
                            let (mut wire, request) = testing::accept_forwarding(&streams, stream)?;
                            let accepted =
                                request.attempt == attempt && request.port == binding.guest_port;
                            sender.send(request).map_err(io::Error::other)?;
                            while !gate.load(Ordering::Acquire) && !stop.is_stopped() {
                                thread::sleep(Duration::from_millis(1));
                            }
                            write_frame(&mut wire, &Response::new(attempt, accepted))?;
                            let (mut application, raw) = UnixStream::pair()?;
                            let app = thread::spawn(move || -> io::Result<()> {
                                let mut request = Vec::new();
                                application.read_to_end(&mut request)?;
                                application.write_all(marker)?;
                                application.write_all(&request)?;
                                application.shutdown(Shutdown::Write)
                            });
                            let result = capsid_relay::relay(
                                OwnedFd::from(raw).into(),
                                wire.into_socket(),
                                stop,
                            );
                            let returned = app.join_named("test application")?;
                            result.and(returned)
                        })?;
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        });
        Ok(Self {
            endpoint: Endpoint {
                upstream: Upstream::Guest(Channel::Vsock { socket }),
                attempt,
                revision: None,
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
        self.stop.stop();
        self.release.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn connect(publication: &TcpPorts) -> io::Result<TcpStream> {
    let binding = &publication.bindings[0];
    let stream = TcpStream::connect((binding.bind_address, binding.host_port.get()))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    Ok(stream)
}

fn exchange(publication: &TcpPorts, bytes: &[u8]) -> io::Result<Vec<u8>> {
    let mut stream = connect(publication)?;
    stream.write_all(bytes)?;
    stream.shutdown(Shutdown::Write)?;
    let mut returned = Vec::new();
    stream.read_to_end(&mut returned)?;
    Ok(returned)
}

#[test]
fn test_actual_listener_distributes_connections_and_keeps_withdrawn_attempt_streams() -> Result {
    let root = tempfile::tempdir()?;
    let mut publication = publications()?;
    let binding = publication.bindings[0].clone();
    let a = Guest::create(root.path(), b"a:", binding.clone(), false)?;
    let b = Guest::create(root.path(), b"b:", binding, false)?;
    let routing = Routing::new(Backends::create(
        vec![a.endpoint.clone(), b.endpoint.clone()],
        None,
    )?);
    publication.start_routed(routing.clone())?;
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
    while publication.load().1.get(&a.endpoint.attempt) != Some(&1) {
        if Instant::now() > deadline {
            return Err("held connection was not counted".into());
        }
        thread::sleep(Duration::from_millis(1));
    }
    routing.replace(Backends::create(vec![b.endpoint.clone()], None)?);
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
fn test_route_withdrawal_fences_an_already_captured_handshake() -> Result {
    let root = tempfile::tempdir()?;
    let mut publication = publications()?;
    let guest = Guest::create(root.path(), b"old:", publication.bindings[0].clone(), true)?;
    let routing = Routing::new(Backends::create(vec![guest.endpoint.clone()], None)?);
    publication.start_routed(routing.clone())?;
    let mut captured = connect(&publication)?;
    captured.write_all(b"request")?;
    guest
        .received
        .recv_timeout(Duration::from_secs(2))
        .map_err(io::Error::other)?;
    routing.clear();
    assert_eq!(publication.load().1.get(&guest.endpoint.attempt), Some(&1));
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
fn test_a_failed_selected_backend_never_replays_the_connection_on_another_target() -> Result {
    let root = tempfile::tempdir()?;
    let mut publication = publications()?;
    let binding = publication.bindings[0].clone();
    let mut unavailable = endpoint(AttemptId::new(), vec![binding.clone()]);
    unavailable.upstream = Upstream::Guest(Channel::Vsock {
        socket: root.path().join("missing.sock"),
    });
    let healthy = Guest::create(root.path(), b"healthy:", binding, false)?;
    let routing = Routing::new(Backends::create(
        vec![unavailable, healthy.endpoint.clone()],
        None,
    )?);
    publication.start_routed(routing)?;
    match exchange(&publication, b"do-not-replay") {
        Ok(bytes) => assert_eq!(bytes, [] as [u8; 0]),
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
fn test_draining_counts_include_handshakes_and_release_independent_attempts() -> Result {
    let connections = Connections::default();
    let old = AttemptId::new();
    let new = AttemptId::new();
    let first = connections.open(old).ok_or("a replica was full")?;
    let second = connections.open(old).ok_or("a replica was full")?;
    let replacement = connections.open(new).ok_or("a replica was full")?;
    assert_eq!(connections.snapshot().1.get(&old), Some(&2));
    drop(first);
    assert_eq!(connections.snapshot().1.get(&old), Some(&1));
    drop(second);
    assert!(!connections.snapshot().1.contains_key(&old));
    assert_eq!(connections.snapshot().1.get(&new), Some(&1));
    drop(replacement);
    assert!(connections.snapshot().1.is_empty());
    Ok(())
}

#[test]
fn test_a_full_replica_is_passed_over_until_one_of_its_connections_ends() -> Result {
    let binding: PublishedPort = "18080:80".parse().map_err(io::Error::other)?;
    let (full, free) = (AttemptId::new(), AttemptId::new());
    let connections = Connections::default();
    let last = connections.open(full).ok_or("full at once")?;
    let _others = (1..MAX_CONNECTIONS)
        .map(|_| connections.open(full).ok_or("full too early"))
        .collect::<Result<Vec<_>, _>>()?;
    let alone = Routing::new(Backends::create(
        vec![endpoint(full, vec![binding.clone()])],
        None,
    )?);
    let both = Routing::new(Backends::create(
        vec![
            endpoint(full, vec![binding.clone()]),
            endpoint(free, vec![binding.clone()]),
        ],
        None,
    )?);
    let service = |routing| Service {
        routing,
        connections: connections.clone(),
        limits: Tcp::default(),
    };
    let (alone, both) = (service(alone), service(both));
    let mut cursor = 0;
    assert!(alone.select(&binding, &mut cursor).is_none());
    for _ in 0..4 {
        let (target, _, _count) = both
            .select(&binding, &mut cursor)
            .ok_or("no replica had room")?;
        assert_eq!(target.attempt, free);
    }

    drop(last);
    assert!(alone.select(&binding, &mut cursor).is_some());
    Ok(())
}

const HOLD: Admission = Admission {
    generation: 1,
    hold: true,
    full: false,
};

fn waiting(publication: &TcpPorts, expected: u32) -> Result {
    let deadline = Instant::now() + Duration::from_secs(2);
    while publication.load().0 != expected {
        if Instant::now() > deadline {
            return Err(format!("{} connections wait", publication.load().0).into());
        }
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

#[test]
fn test_a_held_connection_reaches_the_first_replica_with_all_it_sent() -> Result {
    let root = tempfile::tempdir()?;
    let mut publication = publications()?;
    let guest = Guest::create(
        root.path(),
        b"woken:",
        publication.bindings[0].clone(),
        false,
    )?;
    let routing = Routing::default();
    publication.start_routed(routing.clone())?;
    publication.admit(&HOLD);
    let mut held = connect(&publication)?;
    held.write_all(b"early")?;
    waiting(&publication, 1)?;
    routing.replace(Backends::create(vec![guest.endpoint.clone()], None)?);
    held.shutdown(Shutdown::Write)?;
    let mut returned = Vec::new();
    held.read_to_end(&mut returned)?;
    assert_eq!(returned, b"woken:early");
    waiting(&publication, 0)
}

#[test]
fn test_a_held_connection_outlives_its_listener() -> Result {
    let root = tempfile::tempdir()?;
    let mut publication = publications()?;
    let binding = publication.bindings[0].clone();
    let guest = Guest::create(root.path(), b"woken:", binding.clone(), false)?;
    let routing = Routing::default();
    publication.start_routed(routing.clone())?;
    publication.admit(&HOLD);
    let mut held = connect(&publication)?;
    held.write_all(b"early")?;
    waiting(&publication, 1)?;
    assert!(publication.listening());
    publication.stop_listening();
    assert!(!publication.listening() && !publication.idle());

    let _supervisor = TcpPorts::bind(&[binding])?;
    routing.replace(Backends::create(vec![guest.endpoint.clone()], None)?);
    held.shutdown(Shutdown::Write)?;
    let mut returned = Vec::new();
    held.read_to_end(&mut returned)?;
    assert_eq!(returned, b"woken:early");
    publication.check()?;
    Ok(())
}

#[test]
fn test_holding_ends_with_the_client_the_limit_or_the_hope_for_a_replica() -> Result {
    let mut publication = publications()?.limited(&Tcp {
        max_waiting: 1,
        ..Tcp::default()
    })?;
    publication.start_routed(Routing::default())?;
    let refused = |publication: &TcpPorts| -> Result {
        let mut byte = [0];
        assert_eq!(connect(publication)?.read(&mut byte)?, 0);
        Ok(())
    };
    refused(&publication)?;
    publication.admit(&HOLD);
    let gone = connect(&publication)?;
    waiting(&publication, 1)?;
    refused(&publication)?;
    drop(gone);
    waiting(&publication, 0)?;
    let mut held = connect(&publication)?;
    waiting(&publication, 1)?;
    publication.admit(&Admission { full: true, ..HOLD });
    let mut byte = [0];
    assert_eq!(held.read(&mut byte)?, 0);
    refused(&publication)
}
