use std::{
    fs, io,
    os::fd::OwnedFd,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

use cell_guest::{
    Error, Result,
    files::nonblocking,
    is_canonical_id,
    transport::{Stream, Transport},
};
use cell_protocol::{
    VERSION,
    ports::WORKSPACE_CLIENT,
    read_frame,
    workspace::{self, ClientRequest, DataResponse},
    write_frame,
};
use clap::ValueEnum;
use rustix::event::{PollFd, PollFlags, Timespec};

use super::{CLIENT, SESSIONS};

const BUFFER_BYTES: usize = 16 * 1024;

const ADMISSION_TIMEOUT: Duration = Duration::from_secs(8);

const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

const POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, PartialEq, Eq, Debug, ValueEnum)]
pub(crate) enum Access {
    ReadOnly,
    ReadWrite,
}

impl Access {
    pub fn argument(self) -> &'static str {
        match self {
            Self::ReadOnly => "read-only",
            Self::ReadWrite => "read-write",
        }
    }

    fn mount_option(self) -> &'static str {
        match self {
            Self::ReadOnly => "ro",
            Self::ReadWrite => "rw",
        }
    }
}

impl From<workspace::Access> for Access {
    fn from(access: workspace::Access) -> Self {
        match access {
            workspace::Access::ReadOnly => Self::ReadOnly,
            workspace::Access::ReadWrite => Self::ReadWrite,
        }
    }
}

#[derive(clap::Args)]
pub(crate) struct ClientArguments {
    grant: String,

    attachment: String,

    attempt: String,

    uid: u32,

    gid: u32,

    #[arg(value_enum)]
    access: Access,
}

pub(crate) fn run(arguments: &ClientArguments) -> Result<()> {
    if !is_canonical_id(&arguments.grant)
        || !is_canonical_id(&arguments.attachment)
        || !is_canonical_id(&arguments.attempt)
    {
        return Err(Error::Rejected(
            "invalid internal workspace client arguments",
        ));
    }

    let boot = cell_guest::boot::load()?;
    if nix::unistd::getppid().as_raw() != 1 || boot.attempt != arguments.attempt {
        return Err(Error::Rejected(
            "workspace client requires its owning guest init",
        ));
    }

    let target = Path::new(SESSIONS).join(&arguments.grant);
    let mut stream = Transport::for_platform(boot.platform).connect(WORKSPACE_CLIENT)?;
    stream.set_read_timeout(Some(ADMISSION_TIMEOUT))?;
    stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
    write_frame(
        &mut stream,
        &ClientRequest {
            version: VERSION,
            attachment: arguments.attachment.clone(),
            grant: arguments.grant.clone(),
        },
    )?;
    match read_frame::<DataResponse>(&mut stream)? {
        DataResponse::Connected { grant } if grant == arguments.grant => {}
        _ => return Err(Error::Rejected("workspace data admission failed")),
    }

    stream.set_nonblocking(true)?;
    let options = format!(
        "passive,direct_io,dir_cache=no,attr_timeout=0,entry_timeout=0,negative_timeout=0,\
         sshfs_sync,allow_other,nodev,nosuid,uid={},gid={},{}",
        arguments.uid,
        arguments.gid,
        arguments.access.mount_option()
    );
    let mut child = Command::new(CLIENT)
        .arg("unused:/data")
        .arg(&target)
        .args(["-f", "-o", &options])
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let input = child.stdin.take().map(OwnedFd::from).map(fs::File::from);
    let output = child.stdout.take().map(OwnedFd::from).map(fs::File::from);
    let result = (|| {
        let (Some(input), Some(output)) = (&input, &output) else {
            return Err(Error::Rejected("workspace client pipes missing"));
        };
        nonblocking(input)?;
        nonblocking(output)?;
        // Keep stdin owned until the serving child is dead. Normal EOF lets
        // SSHFS unmount on its own and hides the failed-mount observation.
        pump(&stream, input, output, &mut child)
    })();
    // Also cover setup failure after spawning. The helper is the only reaper
    // for SSHFS; guest PID 1 owns this helper and can kill its entire group.
    if child.try_wait()?.is_none() {
        child.kill()?;
    }

    child.wait()?;
    drop(input);
    result
}

#[derive(Default)]
struct Pending {
    bytes: Vec<u8>,
    offset: usize,
}

impl Pending {
    fn read(&mut self, mut source: impl io::Read) -> io::Result<()> {
        if !self.bytes.is_empty() {
            return Ok(());
        }

        let mut buffer = [0; BUFFER_BYTES];
        match source.read(&mut buffer) {
            Ok(0) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "workspace transport closed",
            )),
            Ok(length) => {
                self.bytes.extend_from_slice(&buffer[..length]);
                Ok(())
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn write(&mut self, mut destination: impl io::Write) -> io::Result<()> {
        if self.bytes.is_empty() {
            return Ok(());
        }
        match destination.write(&self.bytes[self.offset..]) {
            Ok(0) => Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "workspace transport stopped writing",
            )),
            Ok(length) => {
                self.offset += length;
                if self.offset == self.bytes.len() {
                    self.bytes.clear();
                    self.offset = 0;
                }
                Ok(())
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

fn pump(stream: &Stream, input: &fs::File, output: &fs::File, child: &mut Child) -> Result<()> {
    let mut to_client = Pending::default();
    let mut to_storage = Pending::default();
    loop {
        if child.try_wait()?.is_some() {
            return Err(Error::Rejected("workspace SSHFS client ended"));
        }

        let events = |read: bool, write: bool| {
            let mut flags = PollFlags::RDHUP;
            if read {
                flags |= PollFlags::IN;
            }

            if write {
                flags |= PollFlags::OUT;
            }
            flags
        };
        let mut poll = [
            PollFd::new(
                stream,
                events(to_client.bytes.is_empty(), !to_storage.bytes.is_empty()),
            ),
            PollFd::new(input, events(false, !to_client.bytes.is_empty())),
            PollFd::new(output, events(to_storage.bytes.is_empty(), false)),
        ];
        let timeout = Timespec::try_from(POLL_INTERVAL)
            .map_err(|_| Error::Rejected("invalid workspace poll interval"))?;
        rustix::event::poll(&mut poll, Some(&timeout))?;
        if poll.iter().any(|fd| {
            fd.revents()
                .intersects(PollFlags::HUP | PollFlags::ERR | PollFlags::NVAL | PollFlags::RDHUP)
        }) {
            return Err(Error::Rejected("workspace transport disconnected"));
        }

        if poll[0].revents().contains(PollFlags::IN) {
            to_client.read(stream)?;
        }

        if poll[1].revents().contains(PollFlags::OUT) {
            to_client.write(input)?;
        }

        if poll[2].revents().contains(PollFlags::IN) {
            to_storage.read(output)?;
        }
        if poll[0].revents().contains(PollFlags::OUT) {
            to_storage.write(stream)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_access_arguments_parse_back_to_the_same_mode() {
        for access in [Access::ReadOnly, Access::ReadWrite] {
            assert_eq!(Access::from_str(access.argument(), false), Ok(access));
        }
    }

    #[test]
    fn test_pump_preserves_bytes_across_short_writes() -> io::Result<()> {
        struct ShortWriter(Vec<u8>);

        impl io::Write for ShortWriter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                let length = bytes.len().min(3);
                self.0.extend_from_slice(&bytes[..length]);
                Ok(length)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let bytes = vec![7; BUFFER_BYTES + 3];
        let mut pending = Pending::default();
        pending.read(bytes.as_slice())?;
        assert_eq!(pending.bytes.len(), BUFFER_BYTES);
        let mut result = ShortWriter(Vec::new());
        while !pending.bytes.is_empty() {
            pending.write(&mut result)?;
        }
        assert_eq!(result.0, bytes[..BUFFER_BYTES]);
        Ok(())
    }
}
