use std::{
    io::{self, Read, Write},
    mem,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::Path,
    process,
    sync::atomic::{AtomicU16, Ordering},
};

use capsid_host::StateLayout;
use capsid_model::RuntimeMode;
use capsid_store::{Authority, ControllerStore};
use capsid_vmm::{Drivers, Firecracker};

use crate::{
    controller::Core,
    management::{self, Disposal},
    preparation::{self, BuilderConcurrency},
    pruning, pull,
    storage::ArtifactCache,
    worker::{Worker, WorkerConfig},
};

pub(crate) type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

const FIRST_PORT: u16 = 20_000;

const LAST_PORT: u16 = 32_000;

static NEXT: AtomicU16 = AtomicU16::new(0);

pub(crate) fn free_address() -> io::Result<SocketAddr> {
    // A per-process start keeps concurrent test binaries apart.
    let start = FIRST_PORT + (process::id() % 4_000) as u16;
    let _ = NEXT.compare_exchange(0, start, Ordering::Relaxed, Ordering::Relaxed);
    for _ in FIRST_PORT..LAST_PORT {
        let port = NEXT.fetch_add(1, Ordering::Relaxed);
        if !(FIRST_PORT..LAST_PORT).contains(&port) {
            NEXT.store(FIRST_PORT, Ordering::Relaxed);
            continue;
        }
        if let Ok(listener) = TcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
            return listener.local_addr();
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AddrInUse,
        "no free loopback test port",
    ))
}

// The host side of a fake guest's forwarding port: answers the Firecracker
// vsock CONNECT line and reads the forwarding request.
pub(crate) fn accept_forwarding(
    stream: &mut (impl Read + Write),
) -> io::Result<capsid_protocol::forwarding::Request> {
    let mut line = Vec::new();
    while !line.ends_with(b"\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        line.push(byte[0]);
    }
    if line != format!("CONNECT {}\n", capsid_protocol::ports::FORWARDING).as_bytes() {
        return Err(io::Error::other("unexpected vsock request"));
    }

    stream.write_all(b"OK 1026\n")?;
    capsid_protocol::read_frame(stream)
}

// Drivers that are never executed.
pub(crate) fn drivers() -> Drivers {
    Drivers {
        executable: "/unused/capsid".into(),
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        }),
        docker: None,
    }
}

pub(crate) fn worker(state: &Path) -> capsid_error::Result<Worker> {
    Worker::open(WorkerConfig::new(
        state.to_owned(),
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
    ))
}

// A controller core over a fresh state directory, as the control actor owns it.
pub(crate) fn core(state: &Path) -> capsid_error::Result<Core> {
    let worker = worker(state)?;
    let images = preparation::Controller::open(
        state,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        None,
        BuilderConcurrency::default(),
    )?;
    let management = management::Controller::open(
        state,
        RuntimeMode::DiagnosticUnjailed,
        drivers(),
        None,
        Disposal::Release,
    )?;
    let store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    ArtifactCache::configure(state, None)?;
    Ok(Core {
        root: state.to_owned(),
        store,
        worker,
        images,
        pruner: pruning::Controller::open(state)?,
        pulls: pull::Controller::open(state, Default::default())?,
        management,
        pool_claims: Default::default(),
        secret_key: None,
    })
}

// Drops the core's controller store before opening it again: a store opened
// while another handle is alive shares that live group instead of replaying.
pub(crate) fn reopen_store(core: &mut Core) -> capsid_error::Result<()> {
    drop(mem::replace(
        &mut core.store,
        ControllerStore::open(&Authority::ephemeral()?)?,
    ));
    core.store = ControllerStore::open(&Authority::isolated(&core.root.controller_db())?)?;
    Ok(())
}
