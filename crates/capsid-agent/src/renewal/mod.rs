mod sockets;

use std::{
    fs::{File, OpenOptions},
    io::{BufRead as _, BufReader},
    ops::Range,
    os::unix::fs::FileExt as _,
    process,
};

use capsid_core::{
    ErrorReport as _, IgnoreNotFound as _, diagnostic,
    procfs::Processes,
    units::{KIB, bytes_usize},
};
use capsid_guest::{Error, Result};

static ZEROS: [u8; bytes_usize(64 * KIB)] = [0; bytes_usize(64 * KIB)];

// How `/proc/<pid>/smaps` shows `MADV_WIPEONFORK`.
const WIPE_ON_FORK: &str = "wf";

// Tells the stopped programs of a restored VM, in the ways a kernel has for it,
// that they are a copy and that nobody is left at the other end of their
// connections. They can go on without knowing, so a failure doesn't end the
// restore.
pub(crate) fn renew() {
    if let Err(error) = wipe_marked_pages() {
        diagnostic::warning!("wiping pages after a restore: {}", error.report());
    }

    if let Err(error) = sockets::end_outside() {
        diagnostic::warning!("ending connections after a restore: {}", error.report());
    }
}

// Zeros the pages that programs marked with `MADV_WIPEONFORK`, by which
// BoringSSL and others notice that their random state was copied.
fn wipe_marked_pages() -> Result<()> {
    for pid in Processes::read()?.pids() {
        if pid != process::id() {
            wipe_process(pid).ignore_not_found()?;
        }
    }
    Ok(())
}

fn wipe_process(pid: u32) -> Result<()> {
    let marked = marked_ranges(pid)?;
    if marked.is_empty() {
        return Ok(());
    }

    let memory = OpenOptions::new()
        .write(true)
        .open(format!("/proc/{pid}/mem"))?;
    for range in marked {
        for start in range.clone().step_by(ZEROS.len()) {
            let piece = ZEROS.len().min(bytes_usize(range.end - start));
            memory.write_all_at(&ZEROS[..piece], start)?;
        }
    }
    Ok(())
}

// The marked mappings that hold anything.
fn marked_ranges(pid: u32) -> Result<Vec<Range<u64>>> {
    let mut marked = Vec::new();
    let mut mapping = 0..0;
    let mut resident = false;
    for line in BufReader::new(File::open(format!("/proc/{pid}/smaps"))?).lines() {
        let line = line?;
        let (name, rest) = line.split_once(' ').unwrap_or((&line, ""));
        match name {
            "Rss:" => resident = rest.trim() != "0 kB",
            "VmFlags:" => {
                if resident && rest.split_whitespace().any(|flag| flag == WIPE_ON_FORK) {
                    marked.push(mapping.clone());
                }
            }
            _ if name.ends_with(':') => {}
            _ => mapping = parse_range(name)?,
        }
    }
    Ok(marked)
}

fn parse_range(text: &str) -> Result<Range<u64>> {
    let address = |text: &str| u64::from_str_radix(text, 16).ok();
    text.split_once('-')
        .and_then(|(start, end)| Some(address(start)?..address(end)?))
        .ok_or_else(|| Error::corrupt("malformed process memory map"))
}
