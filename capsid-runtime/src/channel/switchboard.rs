use std::{
    collections::VecDeque,
    io::{self, Read as _, Write as _},
    os::{
        fd::{AsFd as _, OwnedFd},
        unix::net::{UnixListener, UnixStream},
    },
    path::Path,
    thread::{self, JoinHandle},
    time::Duration,
};

use capsid_core::{ErrorReport as _, diagnostic};
use capsid_host::{
    StateRoot,
    net::{bind_std_socket_for, receive_descriptor, send_descriptor},
};
use capsid_protocol::{boot::guest_socket, ports};
use rustix::{
    event::{EventfdFlags, PollFd, PollFlags, eventfd, poll},
    io::{Errno, write},
    net::{RecvFlags, recv},
    process::geteuid,
};

use super::guest_user;
use crate::{LaunchSpec, Result, RuntimeConfig};

// The ports that the agent takes connections on.
const PORTS: [u32; 4] = [ports::GUEST, ports::FORWARDING, ports::SESSION, ports::COPY];

// The agent has one connection waiting on each port. Whatever else the guest opens
// is closed again.
const MAX_WAITING: usize = 4;

const RETRY_DELAY: Duration = Duration::from_millis(100);

// Connects callers on the host to the agent of a guest without vsock.
//
// The agent dials out: a socket that a guest binds in a directory of the host keeps
// gVisor from saving it. On each port it keeps a connection that waits here, and
// dials again once that one serves a caller, or was cut because the guest was saved.
pub struct Switchboard {
    stop: OwnedFd,

    thread: Option<JoinHandle<()>>,
}

impl Switchboard {
    // Starts one for `launch`, unless its runtime has vsock.
    pub fn start(state: &StateRoot, launch: &LaunchSpec<'_>) -> Result<Option<Self>> {
        if matches!(launch.runtime, RuntimeConfig::Firecracker(_)) {
            return Ok(None);
        }

        let directory = state.instance(launch.instance);
        Self::open(
            &directory.channel(),
            guest_user(launch.mode),
            &directory.calls(),
        )
        .map(Some)
    }

    pub(crate) fn open(channel: &Path, guest: u32, calls: &Path) -> Result<Self> {
        let lines = PORTS
            .into_iter()
            .map(|port| {
                Ok(Line {
                    port,
                    listener: bind_std_socket_for(&guest_socket(channel, port), guest)?,
                    waiting: VecDeque::new(),
                    answered: false,
                })
            })
            .collect::<Result<_>>()?;
        let stop = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
        let mut board = Board {
            stop: stop.try_clone()?,
            lines,
            calls: bind_std_socket_for(calls, geteuid().as_raw())?,
            callers: Vec::new(),
        };
        let thread = thread::Builder::new()
            .name("switchboard".into())
            .spawn(move || {
                if let Err(error) = board.run() {
                    diagnostic::error!("switchboard: {}", error.report());
                }
            })?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}

impl Drop for Switchboard {
    fn drop(&mut self) {
        let _ = write(&self.stop, &1_u64.to_ne_bytes());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

// Asks the switchboard behind `calls` for a connection to the agent's `port`.
pub(crate) fn call(calls: &UnixStream, port: u32) -> io::Result<UnixStream> {
    (&*calls).write_all(&port.to_ne_bytes())?;
    let (_, line) = receive_descriptor(calls, &mut [0])?;
    let line = UnixStream::from(line.ok_or(io::ErrorKind::ConnectionRefused)?);
    line.set_nonblocking(false)?;
    Ok(line)
}

// The agent's connections on one port.
struct Line {
    port: u32,

    listener: UnixListener,

    waiting: VecDeque<UnixStream>,

    // Whether the agent has dialed yet. Callers wait for one that has and is away
    // for a moment, but not for one that is still starting.
    answered: bool,
}

struct Caller {
    connection: UnixStream,

    port: Option<u32>,
}

struct Board {
    stop: OwnedFd,

    lines: Vec<Line>,

    calls: UnixListener,

    callers: Vec<Caller>,
}

impl Board {
    fn run(&mut self) -> io::Result<()> {
        while self.wait()? {
            if let Err(error) = self.serve() {
                diagnostic::warning!("switchboard: {}", error.report());
                thread::sleep(RETRY_DELAY);
            }
        }
        Ok(())
    }

    // Waits until there is something to do, or answers that it is over.
    fn wait(&self) -> io::Result<bool> {
        let mut sockets = vec![
            PollFd::new(&self.stop, PollFlags::IN),
            PollFd::new(&self.calls, PollFlags::IN),
        ];
        for line in &self.lines {
            sockets.push(PollFd::new(&line.listener, PollFlags::IN));
            // Tells only when they are cut.
            let waiting = line.waiting.iter();
            sockets.extend(waiting.map(|socket| PollFd::new(socket, PollFlags::empty())));
        }

        for caller in &self.callers {
            let mut events = PollFlags::empty();
            events.set(PollFlags::IN, caller.port.is_none());
            sockets.push(PollFd::new(&caller.connection, events));
        }

        match poll(&mut sockets, None) {
            Ok(_) | Err(Errno::INTR) => {}
            Err(error) => return Err(error.into()),
        }
        Ok(sockets
            .first()
            .is_some_and(|stop| stop.revents().is_empty()))
    }

    fn serve(&mut self) -> io::Result<()> {
        for line in &mut self.lines {
            line.waiting.retain(|socket| !was_cut(socket));
            while let Some(socket) = accept(&line.listener)? {
                line.answered = true;
                if line.waiting.len() < MAX_WAITING {
                    line.waiting.push_back(socket);
                }
            }
        }

        while let Some(connection) = accept(&self.calls)? {
            self.callers.push(Caller {
                connection,
                port: None,
            });
        }

        let lines = &mut self.lines;
        self.callers.retain_mut(|caller| caller.waits(lines));
        Ok(())
    }
}

impl Caller {
    // Connects the caller, if the agent has a connection for it, and says whether it
    // waits on.
    fn waits(&mut self, lines: &mut [Line]) -> bool {
        let port = match self.port {
            Some(_) if was_cut(&self.connection) => return false,
            Some(port) => port,
            None => {
                let mut port = [0; size_of::<u32>()];
                match self.connection.read_exact(&mut port) {
                    Ok(()) => *self.port.insert(u32::from_ne_bytes(port)),
                    Err(error) => return error.kind() == io::ErrorKind::WouldBlock,
                }
            }
        };
        let Some(line) = lines.iter_mut().find(|line| line.port == port) else {
            return false;
        };
        if let Some(socket) = line.waiting.pop_front() {
            // It is the agent's to dial again if the caller is gone.
            let _ = send_descriptor(&self.connection, socket.as_fd());
            return false;
        }
        line.answered
    }
}

fn accept(listener: &UnixListener) -> io::Result<Option<UnixStream>> {
    match listener.accept() {
        Ok((socket, _)) => {
            socket.set_nonblocking(true)?;
            Ok(Some(socket))
        }
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
        Err(error) => Err(error),
    }
}

fn was_cut(socket: &UnixStream) -> bool {
    match recv(socket, &mut [0], RecvFlags::PEEK | RecvFlags::DONTWAIT) {
        Ok((_, received)) => received == 0,
        Err(error) => error != Errno::AGAIN,
    }
}
