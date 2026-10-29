//! Local Cell socket for bound ledgers, spliced to the host over vsock.
//!
//! The agent forwards bytes only. The host attaches this VM's identity and
//! enforces bindings, so nothing the application sends can change who it is.

use std::{
    fs,
    io::{self, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use cell_protocol::ledger::{BOOT_ARGUMENT, LOOPBACK, MAX_CONNECTIONS, PORT, SOCKET};
use nix::mount::{MsFlags, mount};
use vsock::{VMADDR_CID_HOST, VsockStream};

/// Serve the local socket when the boot configuration binds ledgers.
pub(crate) fn start(cmdline: &str) -> io::Result<()> {
    if !cmdline
        .split_whitespace()
        .any(|argument| argument == BOOT_ARGUMENT)
    {
        return Ok(());
    }
    let socket = Path::new("/run/app").join(SOCKET.trim_start_matches('/'));
    let directory = socket
        .parent()
        .ok_or_else(|| io::Error::other("ledger socket has no parent"))?;
    fs::create_dir_all(directory)?;
    // Keep the socket off the persistent application overlay.
    mount(
        Some("tmpfs"),
        directory,
        Some("tmpfs"),
        MsFlags::MS_NODEV | MsFlags::MS_NOSUID | MsFlags::MS_NOEXEC,
        Some("mode=0755,size=64k"),
    )?;
    let unix = UnixListener::bind(&socket)?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o666))?;
    let tcp = TcpListener::bind(LOOPBACK)?;
    let active = Arc::new(AtomicUsize::new(0));
    let shared = Arc::clone(&active);
    thread::spawn(move || serve(unix.incoming(), &shared));
    thread::spawn(move || serve(tcp.incoming(), &active));
    Ok(())
}

fn serve<S: Local>(incoming: impl Iterator<Item = io::Result<S>>, active: &Arc<AtomicUsize>) {
    for local in incoming {
        let Ok(local) = local else { continue };
        if active.fetch_add(1, Ordering::AcqRel) >= MAX_CONNECTIONS {
            active.fetch_sub(1, Ordering::AcqRel);
            continue;
        }
        let active = Arc::clone(active);
        thread::spawn(move || {
            if let Err(error) = splice(local) {
                eprintln!("ledger socket: {error}");
            }
            active.fetch_sub(1, Ordering::AcqRel);
        });
    }
}

/// A local client connection the agent splices to the host.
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

fn splice<S: Local>(local: S) -> io::Result<()> {
    let host = VsockStream::connect_with_cid_port(VMADDR_CID_HOST, PORT)?;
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
        .map_err(|_| io::Error::other("ledger socket upload panicked"))??;
    result.map(|_| ())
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
