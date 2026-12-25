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
use capsid_protocol::{
    forwarding::{MAX_CONNECTIONS, Request, Response},
    write_frame,
};
use capsid_relay::{StopFlag, Streams};
use capsid_runtime::Channel;

use super::*;
use crate::testing;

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
