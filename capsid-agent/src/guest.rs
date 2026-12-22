use std::{
    ffi::CString,
    fs,
    io::{self, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    sync::Arc,
    thread,
};

use capsid_core::{ErrorReport, diagnostic, thread::JoinExt as _};
use capsid_guest::{Acceptor, Error, Result, transport::Transport};
use capsid_protocol::{
    boot::{Platform, RUN_OPTIONS},
    guest::{LOOPBACK, MAX_CONNECTIONS, SOCKET},
    ports,
};
use rustix::mount::{MountFlags, mount};

use crate::{
    connections::{Connections, Entered},
    local_api::{self, Head},
    platform,
    storage::{self, Gateway, Storage},
    wakefulness::{self, Wakefulness},
};

// What the agent answers on the guest API itself.
#[derive(Clone)]
struct Answerers {
    storage: Arc<Storage>,

    wakefulness: Arc<Wakefulness>,
}

// Serves the guest API: the storage of a durable sandbox and the sandbox's
// own lifecycle here, and the rest through the host.
pub(crate) fn start(transport: &Transport, wakefulness: &Arc<Wakefulness>) -> Result<Arc<Storage>> {
    let socket = platform::application_root().join(SOCKET.trim_start_matches('/'));
    let directory = socket
        .parent()
        .ok_or_else(|| Error::invalid("local socket has no parent"))?;
    fs::create_dir_all(directory)?;
    // Keep the socket off persistent application storage. A container runtime
    // mounts this tmpfs itself.
    if platform::current() == Platform::Vm {
        let options = CString::new(RUN_OPTIONS).map_err(io::Error::from)?;
        mount(
            "tmpfs",
            directory,
            "tmpfs",
            MountFlags::NODEV | MountFlags::NOSUID | MountFlags::NOEXEC,
            options.as_c_str(),
        )?;
    }

    let storage = Storage::new(
        Box::new(Gateway::new(transport.clone())),
        platform::data_root(),
    );
    let unix = UnixListener::bind(&socket)?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o666))?;
    let connections = Connections::default();
    let shared = connections.clone();
    let answerers = Answerers {
        storage: Arc::clone(&storage),
        wakefulness: Arc::clone(wakefulness),
    };
    let host = transport.clone();
    let served = answerers.clone();
    thread::Builder::new()
        .name("guest-api-unix".into())
        .spawn(move || serve(unix.incoming(), &shared, &host, &served))?;
    // On the host the loopback address is the host's own, which every other
    // instance and process shares, so the API stays on the socket.
    if platform::current() != Platform::Host {
        let tcp = TcpListener::bind(LOOPBACK)?;
        let host = transport.clone();
        thread::Builder::new()
            .name("guest-api-tcp".into())
            .spawn(move || serve(tcp.incoming(), &connections, &host, &answerers))?;
    }
    Ok(storage)
}

fn serve<S: Local>(
    incoming: impl Iterator<Item = io::Result<S>>,
    connections: &Connections,
    transport: &Transport,
    answerers: &Answerers,
) {
    let mut acceptor = Acceptor::new("guest API");
    for local in incoming {
        let answered = local.and_then(|local| {
            connections
                .enter_within(MAX_CONNECTIONS)
                .map(|entered| spawn_answer(local, entered, transport.clone(), answerers.clone()))
                .transpose()
        });
        acceptor.admit(answered);
    }
}

fn spawn_answer<S: Local>(
    local: S,
    entered: Entered,
    transport: Transport,
    answerers: Answerers,
) -> io::Result<()> {
    thread::Builder::new()
        .name("guest-api-call".into())
        .spawn(move || {
            let _entered = entered;
            if let Err(error) = answer(local, &transport, &answerers) {
                diagnostic::warning!("local socket: {}", error.report());
            }
        })?;
    Ok(())
}

// Answers a request to the storage or the lifecycle here, and passes any
// other to the host byte for byte, the head already read included.
fn answer<S: Local>(mut local: S, transport: &Transport, answerers: &Answerers) -> Result<()> {
    let head = local_api::read_head(&mut local)?;
    if storage::serves(&head) {
        storage::serve(&answerers.storage, &head, &mut local);
        let _ = Local::shutdown(&local, Shutdown::Both);
        return Ok(());
    }

    if wakefulness::serves(&head) {
        wakefulness::serve(&answerers.wakefulness, &head, &mut local);
        let _ = Local::shutdown(&local, Shutdown::Both);
        return Ok(());
    }

    splice(local, &head, transport)
}

trait Local: Read + Write + Send + Sized + 'static {
    fn try_clone(&self) -> io::Result<Self>;

    fn shutdown(&self, how: Shutdown) -> io::Result<()>;
}

impl Local for UnixStream {
    fn try_clone(&self) -> io::Result<Self> {
        Self::try_clone(self)
    }

    fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        Self::shutdown(self, how)
    }
}

impl Local for TcpStream {
    fn try_clone(&self) -> io::Result<Self> {
        Self::try_clone(self)
    }

    fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        Self::shutdown(self, how)
    }
}

fn splice<S: Local>(local: S, head: &Head, transport: &Transport) -> Result<()> {
    let mut host = transport.open(ports::GUEST_API)?;
    host.write_all(&head.bytes)?;
    let mut upload_from = Local::try_clone(&local)?;
    let mut upload_to = host.try_clone()?;
    let hangup = head.hangup();
    let upload = thread::Builder::new()
        .name("guest-api-upload".into())
        .spawn(move || {
            let result = copy(&mut upload_from, &mut upload_to);
            // The host takes the end of a request for a client that left, and
            // one that only has no more to send still waits for its answer.
            if hangup {
                let _ = upload_to.shutdown(Shutdown::Both);
            }
            result
        })?;
    let mut download_from = host;
    let mut download_to = local;
    let result = copy(&mut download_from, &mut download_to);
    let _ = Local::shutdown(&download_to, Shutdown::Both);
    let _ = download_from.shutdown(Shutdown::Both);
    upload.join_named("local socket upload")??;
    result?;
    Ok(())
}

fn copy(from: &mut impl Read, to: &mut impl Write) -> io::Result<u64> {
    match io::copy(from, to) {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
            ) =>
        {
            Ok(0)
        }
        result => result,
    }
}
