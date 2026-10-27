//! One trusted client process owns SSHFS and a bounded, nonblocking byte pump.

use std::fs;
use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec};
use rustix::fs::OFlags;
use vsock::{VMADDR_CID_HOST, VsockStream};

use cell_protocol::workspace::{self, ClientRequest, DataResponse};

const BUFFER_BYTES: usize = 16 * 1024;

pub(super) fn run(args: &[String]) -> io::Result<()> {
    if args.len() != 6 || !super::canonical_id(&args[0]) || !super::canonical_id(&args[1]) {
        return Err(io::Error::other(
            "invalid internal workspace client arguments",
        ));
    }
    let expected_attempt = format!("cell.attempt={}", args[2]);
    if nix::unistd::getppid().as_raw() != 1
        || !super::canonical_id(&args[2])
        || !fs::read_to_string("/proc/cmdline")?
            .split_whitespace()
            .any(|arg| arg == expected_attempt)
    {
        return Err(io::Error::other(
            "workspace client requires its owning guest init",
        ));
    }
    let uid = args[3].parse::<u32>().map_err(io::Error::other)?;
    let gid = args[4].parse::<u32>().map_err(io::Error::other)?;
    if !matches!(args[5].as_str(), "ro" | "rw") {
        return Err(io::Error::other("invalid workspace client access hint"));
    }
    let target = Path::new("/run/cell-workspaces/sessions").join(&args[0]);
    let mut stream = VsockStream::connect_with_cid_port(VMADDR_CID_HOST, workspace::CLIENT_PORT)?;
    stream.set_read_timeout(Some(Duration::from_secs(8)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    cell_protocol::write_frame(
        &mut stream,
        &ClientRequest {
            version: workspace::MOUNT_VERSION,
            attachment: args[1].clone(),
            grant: args[0].clone(),
        },
    )?;
    match cell_protocol::read_frame::<DataResponse>(&mut stream)? {
        DataResponse::Connected { grant } if grant == args[0] => {}
        _ => return Err(io::Error::other("workspace data admission failed")),
    }
    stream.set_nonblocking(true)?;
    let mut child = Command::new(super::CLIENT)
        .arg("unused:/data").arg(&target).arg("-f").arg("-o")
        .arg(format!("passive,direct_io,dir_cache=no,attr_timeout=0,entry_timeout=0,negative_timeout=0,sshfs_sync,allow_other,nodev,nosuid,uid={uid},gid={gid},{}", args[5]))
        .env_clear().stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
    let input = child.stdin.take().map(OwnedFd::from).map(fs::File::from);
    let output = child.stdout.take().map(OwnedFd::from).map(fs::File::from);
    let result = (|| {
        let input = input
            .as_ref()
            .ok_or_else(|| io::Error::other("workspace client input missing"))?;
        let output = output
            .as_ref()
            .ok_or_else(|| io::Error::other("workspace client output missing"))?;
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

fn nonblocking(fd: &impl AsFd) -> io::Result<()> {
    let flags = rustix::fs::fcntl_getfl(fd)?;
    rustix::fs::fcntl_setfl(fd, flags | OFlags::NONBLOCK)?;
    Ok(())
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

fn pump(
    stream: &VsockStream,
    input: &fs::File,
    output: &fs::File,
    child: &mut std::process::Child,
) -> io::Result<()> {
    let mut to_client = Pending::default();
    let mut to_storage = Pending::default();
    loop {
        if child.try_wait()?.is_some() {
            return Err(io::Error::other("workspace SSHFS client ended"));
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
        rustix::event::poll(
            &mut poll,
            Some(&Timespec {
                tv_sec: 0,
                tv_nsec: 100_000_000,
            }),
        )?;
        if poll.iter().any(|fd| {
            fd.revents()
                .intersects(PollFlags::HUP | PollFlags::ERR | PollFlags::NVAL | PollFlags::RDHUP)
        }) {
            return Err(io::Error::other("workspace transport disconnected"));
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
