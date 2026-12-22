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

// What the VMM's userfaultfd reports next.
enum Step {
    Fault(u64),

    // The balloon gives the page at this address back.
    Remove(u64),
}

// Guest memory whose pages, as the kernel's, are filled once and kept until
// they are given back.
struct FakeGuest {
    memory: Vec<u8>,

    present: Vec<bool>,

    steps: VecDeque<Step>,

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

    // Writes `bytes` into the pages at `address` that aren't there yet.
    fn fill(&mut self, address: u64, bytes: &[u8]) -> Result<()> {
        let offset = Self::offset(address)?;
        let page = to_usize(PAGE, "page")?;
        for (index, chunk) in bytes.chunks(page).enumerate() {
            let at = offset + index * page;
            if !self.present[at / page] {
                self.memory[at..at + chunk.len()].copy_from_slice(chunk);
                self.present[at / page] = true;
            }
        }
        Ok(())
    }
}

impl Guest for FakeGuest {
    fn next_fault(&mut self) -> Result<Option<u64>> {
        while let Some(step) = self.steps.pop_front() {
            match step {
                Step::Fault(address) => return Ok(Some(address)),
                Step::Remove(address) => {
                    let page = Self::offset(address)? / to_usize(PAGE, "page")?;
                    self.present[page] = false;
                }
            }
        }
        Ok(None)
    }

    fn copy(&mut self, address: u64, bytes: &[u8], page: u64) -> Result<()> {
        assert_eq!(page, PAGE);
        self.fill(address, bytes)?;
        self.calls.push(Call::Copy(address, bytes.len()));
        Ok(())
    }

    fn zero(&mut self, address: u64, length: u64, _page: u64) -> Result<()> {
        self.fill(address, &vec![0; to_usize(length, "length")?])?;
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
    guest_with(faults.into_iter().map(Step::Fault))
}

fn guest_with(steps: impl IntoIterator<Item = Step>) -> Result<FakeGuest> {
    Ok(FakeGuest {
        memory: vec![0xEE; to_usize(LENGTH, "length")?],
        present: vec![false; to_usize(LENGTH / PAGE, "pages")?],
        steps: steps.into_iter().collect(),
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
fn test_a_fault_on_a_placed_piece_keeps_a_page_that_is_there_and_zeros_one_given_back()
-> testing::Result {
    let data = memory()?;
    let placement = Placement::create(regions(), LENGTH)?;
    // The second fault came before the copy that answered the first.
    let (_directory, file) = sealed(&data)?;
    let mut guest = guest([BASES[0] + 10, BASES[0] + PAGE + 10])?;
    serve(&mut Pieces::new(file, None), &placement, &mut guest)?;
    assert_eq!(
        guest.calls[1..3],
        [
            Call::Zero(BASES[0] + PAGE, PAGE),
            Call::Wake(BASES[0] + PAGE)
        ]
    );
    assert_eq!(guest.memory, data);

    // The balloon gave the page back after its piece was placed.
    let (_again, file) = sealed(&data)?;
    let mut guest = guest_with([
        Step::Fault(BASES[0] + 10),
        Step::Remove(BASES[0] + PAGE),
        Step::Fault(BASES[0] + PAGE + 10),
    ])?;
    serve(&mut Pieces::new(file, None), &placement, &mut guest)?;
    let mut expected = data;
    let page = to_usize(PAGE, "page")?;
    expected[page..2 * page].fill(0);
    assert_eq!(guest.memory, expected);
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
