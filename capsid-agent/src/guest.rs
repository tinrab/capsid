use std::{
    fs,
    io::{self, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use capsid_protocol::{
    boot::{CONTAINER_PROXY, Platform},
    guest::{LOOPBACK, MAX_CONNECTIONS, SOCKET},
    ports,
};
use nix::mount::{MsFlags, mount};

use capsid_guest::{Error, Result, transport::Transport};

use crate::platform;

pub(crate) fn start(transport: &Transport) -> Result<()> {
    let socket = platform::application_root().join(SOCKET.trim_start_matches('/'));
    let directory = socket
        .parent()
        .ok_or(Error::Invalid("local socket has no parent"))?;
    fs::create_dir_all(directory)?;
    // Keep the socket off persistent application storage. A container runtime
    // mounts this tmpfs itself.
    if platform::current() == Platform::Vm {
        mount(
            Some("tmpfs"),
            directory,
            Some("tmpfs"),
            MsFlags::MS_NODEV | MsFlags::MS_NOSUID | MsFlags::MS_NOEXEC,
            Some("mode=0755,size=64k"),
        )?;
    }

    let unix = UnixListener::bind(&socket)?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o666))?;
    let tcp = TcpListener::bind(LOOPBACK)?;
    let active = Arc::new(AtomicUsize::new(0));
    let shared = Arc::clone(&active);
    let host = transport.clone();
    thread::spawn(move || serve(unix.incoming(), &shared, &host, ports::GUEST_API));
    let host = transport.clone();
    thread::spawn(move || serve(tcp.incoming(), &active, &host, ports::GUEST_API));
    Ok(())
}

pub(crate) fn start_proxy(transport: &Transport) -> Result<()> {
    let tcp = TcpListener::bind(CONTAINER_PROXY)?;
    let active = Arc::new(AtomicUsize::new(0));
    let host = transport.clone();
    thread::spawn(move || serve(tcp.incoming(), &active, &host, ports::EGRESS));
    Ok(())
}

fn serve<S: Local>(
    incoming: impl Iterator<Item = io::Result<S>>,
    active: &Arc<AtomicUsize>,
    transport: &Transport,
    port: u32,
) {
    for local in incoming {
        let Ok(local) = local else { continue };
        if active.fetch_add(1, Ordering::AcqRel) >= MAX_CONNECTIONS {
            active.fetch_sub(1, Ordering::AcqRel);
            continue;
        }

        let active = Arc::clone(active);
        let transport = transport.clone();
        thread::spawn(move || {
            if let Err(error) = splice(local, &transport, port) {
                eprintln!("local socket: {}", capsid_guest::diagnostic(&error));
            }

            active.fetch_sub(1, Ordering::AcqRel);
        });
    }
}

trait Local: Read + Write + Send + Sized + 'static {
    fn try_clone(&self) -> io::Result<Self>;

    fn shutdown(&self, how: Shutdown) -> io::Result<()>;
}

impl Local for UnixStream {
    fn try_clone(&self) -> io::Result<Self> {
        UnixStream::try_clone(self)
    }

    fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        UnixStream::shutdown(self, how)
    }
}

impl Local for TcpStream {
    fn try_clone(&self) -> io::Result<Self> {
        TcpStream::try_clone(self)
    }

    fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        TcpStream::shutdown(self, how)
    }
}

fn splice<S: Local>(local: S, transport: &Transport, port: u32) -> Result<()> {
    let host = transport.connect(port)?;
    let mut upload_from = Local::try_clone(&local)?;
    let mut upload_to = host.try_clone()?;
    let upload = thread::spawn(move || {
        let result = copy(&mut upload_from, &mut upload_to);
        let _ = upload_to.shutdown(Shutdown::Write);
        result
    });
    let mut download_from = host;
    let mut download_to = local;
    let result = copy(&mut download_from, &mut download_to);
    let _ = Local::shutdown(&download_to, Shutdown::Both);
    let _ = download_from.shutdown(Shutdown::Both);
    upload
        .join()
        .map_err(|_| Error::Internal("local socket upload panicked"))??;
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
