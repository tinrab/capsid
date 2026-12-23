use std::{
    collections::VecDeque,
    io::{self, IoSliceMut, Read, Write as _},
    mem::MaybeUninit,
    os::{
        fd::OwnedFd,
        unix::net::{UnixListener, UnixStream},
    },
    path::Path,
    thread::{self, JoinHandle},
    time::Duration,
};

use capsid_core::{
    ErrorReport, diagnostic, len_u64,
    thread::JoinExt as _,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::{
    NOBODY, net,
    secret::{PIECE_BYTES, SealedFile, Value},
    userfault::{Event, Filled, Userfault},
};
use capsid_model::RuntimeMode;
use capsid_runtime::firecracker::MEMORY_SOCKET;
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::Errno,
    net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, recvmsg, sockopt},
    process::{self, PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use serde::Deserialize;

use crate::conversion::to_usize;

const ACCEPT_TIMEOUT: Duration = Duration::from_secs(10);

const ACCEPT_INTERVAL: Duration = Duration::from_millis(5);

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

const MAX_HANDSHAKE_BYTES: usize = bytes_usize(64 * KIB);

// A region of guest memory as Firecracker's handshake describes it: where it
// is in the VMM, and where its bytes start in the memory file.
// no-slop-allow: require-deny-unknown-fields -- Firecracker writes it, and may say more
#[derive(Debug, Clone, Copy, Deserialize)]
struct Region {
    base_host_virt_addr: u64,

    size: u64,

    offset: u64,

    page_size: u64,
}

// A thread that serves a restored VM's memory from its sealed file through
// Firecracker's `Uffd` backend: it opens the piece that holds each fault,
// fills every other piece in order between faults, and then exits, so the
// plaintext is never written to disk. If it fails before the memory is
// whole, it kills the VMM, whose untouched memory would otherwise read as
// zeros.
pub struct PageServer {
    thread: JoinHandle<Result<()>>,
}

impl PageServer {
    pub fn start(pieces: Pieces, vm: &Path, mode: RuntimeMode) -> Result<Self> {
        let vmm = match mode {
            RuntimeMode::Jailed => NOBODY,
            RuntimeMode::Confined => process::geteuid().as_raw(),
        };
        let listener = net::bind_std_socket_for(&vm.join(MEMORY_SOCKET), vmm)?;
        let thread = thread::Builder::new()
            .name("page server".into())
            .spawn(move || run(&listener, vmm, pieces))?;
        Ok(Self { thread })
    }

    pub fn join(self) -> Result<()> {
        self.thread.join_named("page server")?
    }
}

fn run(listener: &UnixListener, vmm: u32, mut pieces: Pieces) -> Result<()> {
    let (stream, process) = accept(listener, vmm)?;
    let result = handshake(&stream).and_then(|(regions, userfault)| {
        let placement = Placement::create(regions, pieces.sealed.length())?;
        serve(
            &mut pieces,
            &placement,
            &mut Served::new(Userfault::new(userfault)),
        )
    });
    let Err(error) = result else {
        return Ok(());
    };

    // A VMM that stopped first needs nothing more.
    if exited(&process)? {
        return Ok(());
    }

    match pidfd_send_signal(&process, Signal::KILL) {
        Ok(()) | Err(Errno::SRCH) => {}
        Err(kill) => {
            diagnostic::error!("the page server could not kill its VMM: {}", kill.report());
        }
    }

    Err(error)
}

// The VMM's connection, from a process of the VMM's user, and a pidfd of that
// process.
fn accept(listener: &UnixListener, vmm: u32) -> Result<(UnixStream, OwnedFd)> {
    let stream = capsid_core::poll_until(ACCEPT_TIMEOUT, ACCEPT_INTERVAL, || {
        match listener.accept() {
            Ok((stream, _)) => Ok(Some(stream)),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(error),
        }
    })?
    .ok_or_else(|| Error::timed_out("the VMM did not connect to the page server"))?;
    let peer = sockopt::socket_peercred(&stream)?;
    if peer.uid.as_raw() != vmm {
        return Err(Error::denied(
            "a process of another user connected to the page server",
        ));
    }

    let process = pidfd_open(peer.pid, PidfdFlags::empty())?;
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(HANDSHAKE_TIMEOUT))?;
    Ok((stream, process))
}

fn exited(process: &OwnedFd) -> Result<bool> {
    let mut fds = [PollFd::new(process, PollFlags::IN)];
    Ok(poll(&mut fds, Some(&Timespec::default()))? > 0)
}

// Reads Firecracker's one message: the regions as JSON, with the
// userfaultfd it created beside them.
fn handshake(stream: &UnixStream) -> Result<(Vec<Region>, OwnedFd)> {
    let mut buffer = vec![0; MAX_HANDSHAKE_BYTES];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let received = recvmsg(
        stream,
        &mut [IoSliceMut::new(&mut buffer)],
        &mut control,
        RecvFlags::CMSG_CLOEXEC,
    )?;
    let userfault = control
        .drain()
        .find_map(|message| match message {
            RecvAncillaryMessage::ScmRights(mut fds) => fds.next(),
            _ => None,
        })
        .ok_or_else(|| Error::invalid("the VMM sent no userfaultfd"))?;

    let mut length = received.bytes;
    loop {
        match serde_json::from_slice(&buffer[..length]) {
            Ok(regions) => return Ok((regions, userfault)),
            // The layout may arrive in more than one read.
            Err(error) if error.is_eof() && length > 0 && length < buffer.len() => {
                let read = (&*stream).read(&mut buffer[length..])?;
                if read == 0 {
                    return Err(Error::invalid("the VMM's memory layout is cut off"));
                }

                length += read;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

// The pieces of a restore's sealed memory. While the worker still copies
// the file from the checkpoint's holder, each piece with data is asked of it
// on `arrivals` before it is read; the answer comes once it has arrived.
pub struct Pieces {
    sealed: SealedFile,

    arrivals: Option<UnixStream>,
}

impl Pieces {
    pub fn new(sealed: SealedFile, arrivals: Option<UnixStream>) -> Self {
        Self { sealed, arrivals }
    }

    fn piece(&mut self, index: u64) -> Result<Option<Value>> {
        if let Some(arrivals) = &mut self.arrivals
            && self.sealed.holds_data(index)
        {
            let (offset, length) = self.sealed.piece_span(index);
            arrivals.write_all(&offset.to_be_bytes())?;
            arrivals.write_all(&length.to_be_bytes())?;
            let mut answer = [1];
            arrivals.read_exact(&mut answer)?;
            if answer != [0] {
                return Err(Error::invalid("the worker sent an invalid answer"));
            }
        }

        Ok(self.sealed.piece(index)?)
    }
}

// Where each piece of the memory file goes in the VMM.
#[derive(Debug)]
struct Placement {
    regions: Vec<Region>,

    length: u64,
}

// Part of a piece that one region holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Span {
    address: u64,

    start: usize,

    end: usize,

    page: u64,
}

impl Placement {
    // Firecracker lays the regions end to end in the memory file.
    fn create(mut regions: Vec<Region>, length: u64) -> Result<Self> {
        regions.sort_by_key(|region| region.offset);
        let mut offset = 0;
        for region in &regions {
            let page = region.page_size;
            if region.offset != offset
                || !page.is_power_of_two()
                || !PIECE_BYTES.is_multiple_of(page)
                || !region.size.is_multiple_of(page)
                || !region.base_host_virt_addr.is_multiple_of(page)
            {
                return Err(Error::invalid(
                    "the VMM's memory layout does not match its checkpoint",
                ));
            }

            offset = offset.saturating_add(region.size);
        }

        if offset != length {
            return Err(Error::invalid(
                "the VMM's memory layout does not match its checkpoint",
            ));
        }

        Ok(Self { regions, length })
    }

    fn pieces(&self) -> u64 {
        self.length.div_ceil(PIECE_BYTES)
    }

    fn region_at(&self, address: u64) -> Option<&Region> {
        self.regions.iter().find(|region| {
            address >= region.base_host_virt_addr
                && address - region.base_host_virt_addr < region.size
        })
    }

    fn piece_at(&self, address: u64) -> Option<u64> {
        let region = self.region_at(address)?;
        Some((region.offset + address - region.base_host_virt_addr) / PIECE_BYTES)
    }

    // The page that holds `address`, as an address and a length.
    fn page_at(&self, address: u64) -> Option<(u64, u64)> {
        let page = self.region_at(address)?.page_size;
        Some((address - address % page, page))
    }

    fn spans(&self, index: u64) -> Result<Vec<Span>> {
        let start = index * PIECE_BYTES;
        let end = self.length.min(start + PIECE_BYTES);
        let mut spans = Vec::new();
        for region in &self.regions {
            let from = start.max(region.offset);
            let to = end.min(region.offset + region.size);
            if from < to {
                spans.push(Span {
                    address: region.base_host_virt_addr + from - region.offset,
                    start: to_usize(from - start, "piece offset")?,
                    end: to_usize(to - start, "piece offset")?,
                    page: region.page_size,
                });
            }
        }
        Ok(spans)
    }
}

// What the page server does to the VMM's memory, which tests fake.
trait Guest {
    fn next_fault(&mut self) -> Result<Option<u64>>;

    fn copy(&mut self, address: u64, bytes: &[u8], page: u64) -> Result<()>;

    fn zero(&mut self, address: u64, length: u64, page: u64) -> Result<()>;

    fn wake(&mut self, address: u64, length: u64) -> Result<()>;

    fn unregister(&mut self, address: u64, length: u64) -> Result<()>;
}

// The VMM's userfaultfd, with the faults read while waiting for a change of
// its memory to be read, which come next.
struct Served {
    userfault: Userfault,

    faults: VecDeque<u64>,
}

impl Served {
    fn new(userfault: Userfault) -> Self {
        Self {
            userfault,
            faults: VecDeque::new(),
        }
    }

    // Reads what waits, so the kernel lets the next fill through. A range
    // the balloon gave back needs nothing now: a later fault in it finds its
    // piece placed and gets a zero page.
    fn read_events(&mut self) -> Result<()> {
        while let Some(event) = self.userfault.next_event()? {
            if let Event::Fault(address) = event {
                self.faults.push_back(address);
            }
        }
        Ok(())
    }

    fn fill(&mut self, fill: impl Fn(&Userfault) -> capsid_host::Result<Filled>) -> Result<()> {
        while fill(&self.userfault)? == Filled::Changing {
            self.read_events()?;
            thread::yield_now();
        }
        Ok(())
    }
}

impl Guest for Served {
    fn next_fault(&mut self) -> Result<Option<u64>> {
        if self.faults.is_empty() {
            self.read_events()?;
        }
        Ok(self.faults.pop_front())
    }

    fn copy(&mut self, address: u64, bytes: &[u8], page: u64) -> Result<()> {
        self.fill(|userfault| userfault.copy(address, bytes, page))
    }

    fn zero(&mut self, address: u64, length: u64, page: u64) -> Result<()> {
        self.fill(|userfault| userfault.zero(address, length, page))
    }

    fn wake(&mut self, address: u64, length: u64) -> Result<()> {
        Ok(self.userfault.wake(address, length)?)
    }

    fn unregister(&mut self, address: u64, length: u64) -> Result<()> {
        Ok(self.userfault.unregister(address, length)?)
    }
}

// Places the piece of each fault as it comes, and the next piece in order
// when none waits, until every piece is placed; then gives the memory back to
// the VMM.
fn serve(pieces: &mut Pieces, placement: &Placement, guest: &mut impl Guest) -> Result<()> {
    let count = placement.pieces();
    let mut placed = vec![false; to_usize(count, "piece count")?];
    let mut next = 0;
    loop {
        while let Some(address) = guest.next_fault()? {
            let index = placement
                .piece_at(address)
                .ok_or_else(|| Error::invalid("the guest faulted outside its memory"))?;
            let slot = to_usize(index, "piece index")?;
            // The fault came before the copy that answered it, or the balloon
            // gave the page back since. A freed page's bytes don't matter, and
            // zeros leave a page that is there as it is.
            if placed[slot] {
                if let Some((page, length)) = placement.page_at(address) {
                    guest.zero(page, length, length)?;
                    guest.wake(page, length)?;
                }

                continue;
            }

            place(pieces, placement, guest, index)?;
            placed[slot] = true;
        }

        while placed.get(to_usize(next, "piece index")?) == Some(&true) {
            next += 1;
        }

        if next == count {
            break;
        }

        place(pieces, placement, guest, next)?;
        placed[to_usize(next, "piece index")?] = true;
    }

    for region in &placement.regions {
        guest.unregister(region.base_host_virt_addr, region.size)?;
    }
    Ok(())
}

fn place(
    pieces: &mut Pieces,
    placement: &Placement,
    guest: &mut impl Guest,
    index: u64,
) -> Result<()> {
    let piece = pieces.piece(index)?;
    for span in placement.spans(index)? {
        match &piece {
            Some(bytes) => guest.copy(
                span.address,
                &bytes.expose()[span.start..span.end],
                span.page,
            )?,
            None => guest.zero(span.address, len_u64(span.end - span.start), span.page)?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
