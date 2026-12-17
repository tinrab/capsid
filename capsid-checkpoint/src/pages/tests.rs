use std::{collections::VecDeque, fs, io::IoSlice, os::fd::AsFd};

use capsid_core::testing;
use capsid_host::secret::{FileBinding, SealingKey, seal_file};
use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
use uuid::Uuid;

use super::*;

const PAGE: u64 = 4096;

// Five pieces, the last short, in two regions whose boundary cuts the second
// piece; the third piece is zeros.
const LENGTH: u64 = 4 * PIECE_BYTES + 2 * PAGE;

const BOUNDARY: u64 = 24 * PAGE;

const BASES: [u64; 2] = [0x1000_0000, 0x2000_0000];

#[derive(Debug, PartialEq, Eq)]
enum Call {
    Copy(u64, usize),
    Zero(u64, u64),
    Wake(u64),
    Unregister(u64),
}

struct FakeGuest {
    memory: Vec<u8>,
    faults: VecDeque<u64>,
    calls: Vec<Call>,
}

impl FakeGuest {
    fn offset(address: u64) -> Result<usize> {
        let offset = if address >= BASES[1] {
            address - BASES[1] + BOUNDARY
        } else {
            address - BASES[0]
        };
        to_usize(offset, "guest offset")
    }
}

impl Guest for FakeGuest {
    fn next_fault(&mut self) -> Result<Option<u64>> {
        Ok(self.faults.pop_front())
    }

    fn copy(&mut self, address: u64, bytes: &[u8], page: u64) -> Result<()> {
        assert_eq!(page, PAGE);
        let offset = Self::offset(address)?;
        self.memory[offset..offset + bytes.len()].copy_from_slice(bytes);
        self.calls.push(Call::Copy(address, bytes.len()));
        Ok(())
    }

    fn zero(&mut self, address: u64, length: u64, _page: u64) -> Result<()> {
        let offset = Self::offset(address)?;
        self.memory[offset..offset + to_usize(length, "length")?].fill(0);
        self.calls.push(Call::Zero(address, length));
        Ok(())
    }

    fn wake(&mut self, address: u64, _length: u64) -> Result<()> {
        self.calls.push(Call::Wake(address));
        Ok(())
    }

    fn unregister(&mut self, address: u64, _length: u64) -> Result<()> {
        self.calls.push(Call::Unregister(address));
        Ok(())
    }
}

fn regions() -> Vec<Region> {
    vec![
        Region {
            base_host_virt_addr: BASES[1],
            size: LENGTH - BOUNDARY,
            offset: BOUNDARY,
            page_size: PAGE,
        },
        Region {
            base_host_virt_addr: BASES[0],
            size: BOUNDARY,
            offset: 0,
            page_size: PAGE,
        },
    ]
}

fn memory() -> Result<Vec<u8>> {
    let mut data: Vec<u8> = (1..=251_u8)
        .cycle()
        .take(to_usize(LENGTH, "length")?)
        .collect();
    let piece = to_usize(PIECE_BYTES, "piece")?;
    data[2 * piece..3 * piece].fill(0);
    Ok(data)
}

fn sealed(data: &[u8]) -> testing::Result<(tempfile::TempDir, SealedFile)> {
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("memory");
    fs::write(&source, data)?;
    let target = directory.path().join("sealed");
    let key = SealingKey::from_bytes(&[3; 32])?;
    let binding = FileBinding {
        artifact: Uuid::from_u128(4),
        file: 1,
    };
    let file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&target)?;
    seal_file(&key, binding, &fs::File::open(&source)?, &file)?;
    file.sync_all()?;
    Ok((
        directory,
        SealedFile::open(&key, binding, fs::File::open(&target)?)?,
    ))
}

fn guest(faults: impl IntoIterator<Item = u64>) -> Result<FakeGuest> {
    Ok(FakeGuest {
        memory: vec![0xEE; to_usize(LENGTH, "length")?],
        faults: faults.into_iter().collect(),
        calls: Vec::new(),
    })
}

#[test]
fn test_the_page_server_places_the_faulted_piece_first_then_the_rest() -> testing::Result {
    let data = memory()?;
    let (_directory, sealed) = sealed(&data)?;
    let placement = Placement::create(regions(), LENGTH)?;
    // A fault in the fourth piece, which sits in the second region.
    let fault = BASES[1] + 3 * PIECE_BYTES - BOUNDARY + 100;
    let mut guest = guest([fault])?;
    serve(&mut Pieces::new(sealed, None), &placement, &mut guest)?;

    assert_eq!(guest.memory, data);
    assert_eq!(
        guest.calls.first(),
        Some(&Call::Copy(BASES[1] + 3 * PIECE_BYTES - BOUNDARY, 65_536))
    );
    // The second piece crosses the boundary, so it lands in both regions.
    assert!(
        guest
            .calls
            .contains(&Call::Copy(BASES[0] + PIECE_BYTES, 32_768))
    );
    assert!(guest.calls.contains(&Call::Copy(BASES[1], 32_768)));
    assert!(guest.calls.contains(&Call::Zero(
        BASES[1] + 2 * PIECE_BYTES - BOUNDARY,
        PIECE_BYTES
    )));
    let copies = guest
        .calls
        .iter()
        .filter(|call| matches!(call, Call::Copy(..)))
        .count();
    assert_eq!(copies, 5);
    assert_eq!(
        guest.calls[guest.calls.len() - 2..],
        [Call::Unregister(BASES[0]), Call::Unregister(BASES[1])]
    );
    Ok(())
}

#[test]
fn test_a_fault_on_a_placed_piece_only_wakes_its_page() -> testing::Result {
    let data = memory()?;
    let (_directory, sealed) = sealed(&data)?;
    let placement = Placement::create(regions(), LENGTH)?;
    let mut guest = guest([BASES[0] + 10, BASES[0] + PAGE + 10])?;
    serve(&mut Pieces::new(sealed, None), &placement, &mut guest)?;
    assert_eq!(guest.calls[1], Call::Wake(BASES[0] + PAGE));
    assert_eq!(guest.memory, data);
    Ok(())
}

#[test]
fn test_a_fault_outside_guest_memory_fails() -> testing::Result {
    let (_directory, sealed) = sealed(&memory()?)?;
    let placement = Placement::create(regions(), LENGTH)?;
    let mut guest = guest([BASES[0] + BOUNDARY])?;
    assert!(serve(&mut Pieces::new(sealed, None), &placement, &mut guest).is_err());
    Ok(())
}

#[test]
fn test_a_layout_that_does_not_match_the_checkpoint_is_refused() {
    assert!(Placement::create(regions(), LENGTH - PAGE).is_err());
    let mut gap = regions();
    gap[0].offset += PAGE;
    assert!(Placement::create(gap, LENGTH + PAGE).is_err());
    let mut huge = regions();
    huge[1].page_size = 2 * 1024 * 1024;
    assert!(Placement::create(huge, LENGTH).is_err());
    let mut unaligned = regions();
    unaligned[1].base_host_virt_addr += 8;
    assert!(Placement::create(unaligned, LENGTH).is_err());
}

#[test]
fn test_the_handshake_reads_the_layout_and_the_userfaultfd() -> testing::Result {
    let (ours, theirs) = UnixStream::pair()?;
    let (passed, _kept) = UnixStream::pair()?;
    let layout = br#"[{"base_host_virt_addr":268435456,"size":4096,"offset":0,"page_size":4096,"page_size_kib":4096}]"#;
    let fds = [passed.as_fd()];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    control.push(SendAncillaryMessage::ScmRights(&fds));
    sendmsg(
        &theirs,
        &[IoSlice::new(layout)],
        &mut control,
        SendFlags::empty(),
    )?;
    let (regions, _fd) = handshake(&ours)?;
    assert_eq!(regions.len(), 1);
    assert_eq!(regions[0].base_host_virt_addr, 0x1000_0000);
    assert_eq!(regions[0].page_size, PAGE);
    Ok(())
}
