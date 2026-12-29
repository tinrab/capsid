use std::{
    cmp::Ordering,
    io::{self, Read, Write},
    ops::Range,
    path::Path,
    str,
};

use capsid_core::len_u64;
use capsid_protocol::{ContentDigest, HashingReader, HashingWriter};

use crate::{
    Entry, Error, MAX_BYTES, MAX_ENTRIES, MAX_PATH, Node, Result, Snapshot, Tree,
    snapshot::ROOT_NAME,
};

const BLOCK: usize = 512;

// The ustar header fields Capsid writes, by their byte ranges.
const NAME: Range<usize> = 0..100;

const MODE: Range<usize> = 100..108;

const OWNER: Range<usize> = 108..116;

const GROUP: Range<usize> = 116..124;

const SIZE: Range<usize> = 124..136;

const MTIME: Range<usize> = 136..148;

const CHECKSUM: Range<usize> = 148..156;

const KIND: usize = 156;

const LINK: Range<usize> = 157..257;

const MAGIC: Range<usize> = 257..263;

const VERSION: Range<usize> = 263..265;

const DEVICE_MAJOR: Range<usize> = 329..337;

const DEVICE_MINOR: Range<usize> = 337..345;

// The longest name or link target a ustar field holds.
const NAME_BYTES: usize = NAME.end;

const PREFIX: &[u8] = b"./";

const PAX_NAME: &[u8] = b"././@PaxHeader";

const PAX_MODE: u32 = 0o644;

const SYMLINK_MODE: u32 = 0o777;

// A PAX header holds a path and a link target, each with its record framing.
const MAX_PAX_BYTES: usize = 2 * (MAX_PATH + PREFIX.len() + 32);

const FILE: u8 = b'0';

const SYMLINK: u8 = b'2';

const DIRECTORY: u8 = b'5';

const PAX: u8 = b'x';

const NOT_CANONICAL: &str = "the archive is not a canonical bundle tar";

struct Parsed {
    mode: u32,

    size: u64,

    kind: u8,
}

// The canonical tar of a snapshot: ustar entries in capture order, the root
// as `./`, owner, group, and mtime 0, a PAX header only for a name or link
// longer than ustar holds, and two zero blocks at the end. Its digest is a
// bundle's ID, so the same files give the same bytes on every host.
impl Snapshot {
    pub fn write_archive(&self, output: &mut impl Write) -> Result<()> {
        for (index, entry) in self.tree.entries.iter().enumerate() {
            let name = archive_name(entry)?;
            match &entry.node {
                Node::Directory { mode } => {
                    write_header(output, &name, *mode, 0, DIRECTORY, b"")?;
                }
                Node::File {
                    mode,
                    bytes,
                    digest,
                } => {
                    write_header(output, &name, *mode, *bytes, FILE, b"")?;
                    self.write_payload(output, index, *bytes, digest)?;
                }
                Node::Symlink { target } => {
                    utf8(target)?;
                    write_header(output, &name, SYMLINK_MODE, 0, SYMLINK, target)?;
                }
            }
        }

        output.write_all(&[0; 2 * BLOCK])?;
        output.flush()?;
        Ok(())
    }

    pub fn archive_digest(&self) -> Result<ContentDigest> {
        let mut output = HashingWriter::new(io::sink());
        self.write_archive(&mut output)?;
        Ok(output.digest())
    }

    fn write_payload(
        &self,
        output: &mut impl Write,
        index: usize,
        length: u64,
        digest: &ContentDigest,
    ) -> Result<()> {
        let mut payload = HashingReader::new(self.payload(index)?.take(length.saturating_add(1)));
        io::copy(&mut payload, output)?;
        if payload.length() != length || payload.digest() != *digest {
            return Err(Error::invalid("copy payload changed before archiving"));
        }

        pad(output, length)
    }

    // Reads a canonical tar into a snapshot and returns it with the digest of
    // the bytes read, refusing a tar that would not write back to the same
    // bytes.
    pub fn read_archive(input: &mut impl Read, scratch: &Path) -> Result<(Self, ContentDigest)> {
        let tree = Tree {
            name: ROOT_NAME.to_vec(),
            contents: true,
            entries: Vec::new(),
        };
        let mut snapshot = Self::create(tree, scratch)?;
        let mut input = HashingReader::new(input);
        let mut total = 0_u64;
        while let Some(entry) = snapshot.read_entry(&mut input, &mut total)? {
            if snapshot.tree.entries.len() == MAX_ENTRIES {
                return Err(Error::invalid("bundle tar exceeds its entry limit"));
            }

            snapshot.add_entry(entry)?;
        }

        if input.read(&mut [0])? != 0 {
            return Err(Error::invalid(NOT_CANONICAL));
        }

        let digest = input.digest();
        snapshot.tree.validate()?;
        let ordered = snapshot
            .tree
            .entries
            .windows(2)
            .all(|pair| capture_order(&pair[0].path, &pair[1].path) == Ordering::Less);
        if !ordered || snapshot.archive_digest()? != digest {
            return Err(Error::invalid(NOT_CANONICAL));
        }
        Ok((snapshot, digest))
    }

    fn read_entry(&self, input: &mut impl Read, total: &mut u64) -> Result<Option<Entry>> {
        let mut block = [0; BLOCK];
        input.read_exact(&mut block)?;
        if block.iter().all(|byte| *byte == 0) {
            input.read_exact(&mut block)?;
            if block.iter().any(|byte| *byte != 0) {
                return Err(Error::invalid(NOT_CANONICAL));
            }
            return Ok(None);
        }

        let (mut name, mut link) = (None, None);
        let mut header = parse_header(&block)?;
        if header.kind == PAX {
            let size = usize::try_from(header.size)
                .ok()
                .filter(|size| *size <= MAX_PAX_BYTES)
                .ok_or_else(|| Error::invalid("bundle tar has an oversized PAX header"))?;
            let mut records = vec![0; size];
            input.read_exact(&mut records)?;
            skip_padding(input, header.size)?;
            (name, link) = pax_records(&records)?;
            input.read_exact(&mut block)?;
            header = parse_header(&block)?;
        }

        let name = name.unwrap_or_else(|| field(&block[NAME]).to_vec());
        let link = link.unwrap_or_else(|| field(&block[LINK]).to_vec());
        let root = self.tree.entries.is_empty();
        let path = entry_path(&name, header.kind == DIRECTORY, root)?;
        let node = match header.kind {
            DIRECTORY => Node::Directory { mode: header.mode },
            SYMLINK => Node::Symlink { target: link },
            FILE => {
                *total = total
                    .checked_add(header.size)
                    .filter(|total| *total <= MAX_BYTES)
                    .ok_or_else(|| Error::invalid("bundle tar exceeds its byte limit"))?;
                let index = self.tree.entries.len();
                let mut output = HashingWriter::new(self.create_payload(index)?);
                let copied = io::copy(&mut input.take(header.size), &mut output)?;
                if copied != header.size {
                    return Err(Error::invalid("bundle tar ends inside a file"));
                }

                skip_padding(input, header.size)?;
                Node::File {
                    mode: header.mode,
                    bytes: header.size,
                    digest: output.digest(),
                }
            }
            _ => return Err(Error::invalid("bundle tar holds an unsupported entry type")),
        };
        Ok(Some(Entry { path, node }))
    }
}

// Paths compare by component, which orders them as a depth-first walk that
// visits each directory's names in byte order, as capture does.
fn capture_order(left: &[u8], right: &[u8]) -> Ordering {
    components(left).cmp(&components(right))
}

fn components(path: &[u8]) -> Vec<&[u8]> {
    if path.is_empty() {
        Vec::new()
    } else {
        path.split(|byte| *byte == b'/').collect()
    }
}

fn archive_name(entry: &Entry) -> Result<Vec<u8>> {
    utf8(&entry.path)?;
    let mut name = PREFIX.to_vec();
    name.extend_from_slice(&entry.path);
    if matches!(entry.node, Node::Directory { .. }) && !entry.path.is_empty() {
        name.push(b'/');
    }
    Ok(name)
}

fn entry_path(name: &[u8], directory: bool, root: bool) -> Result<Vec<u8>> {
    if root {
        return if name == PREFIX && directory {
            Ok(Vec::new())
        } else {
            Err(Error::invalid(
                "a bundle tar starts with its root directory ./",
            ))
        };
    }

    let path = name
        .strip_prefix(PREFIX)
        .ok_or_else(|| Error::invalid("bundle tar paths start with ./"))?;
    let path = if directory {
        path.strip_suffix(b"/")
            .ok_or_else(|| Error::invalid(NOT_CANONICAL))?
    } else {
        path
    };
    Ok(path.to_vec())
}

fn utf8(bytes: &[u8]) -> Result<()> {
    if str::from_utf8(bytes).is_err() {
        return Err(Error::invalid(
            "bundle paths and link targets must be UTF-8",
        ));
    }
    Ok(())
}

fn write_header(
    output: &mut impl Write,
    name: &[u8],
    mode: u32,
    size: u64,
    kind: u8,
    link: &[u8],
) -> Result<()> {
    if name.len() > NAME_BYTES || link.len() > NAME_BYTES {
        let mut records = Vec::new();
        if link.len() > NAME_BYTES {
            records.extend(pax_record("linkpath", link));
        }

        if name.len() > NAME_BYTES {
            records.extend(pax_record("path", name));
        }

        let records_size = len_u64(records.len());
        output.write_all(&ustar(PAX_NAME, PAX_MODE, records_size, PAX, b""))?;
        output.write_all(&records)?;
        pad(output, records_size)?;
    }

    output.write_all(&ustar(name, mode, size, kind, link))?;
    Ok(())
}

fn ustar(name: &[u8], mode: u32, size: u64, kind: u8, link: &[u8]) -> [u8; BLOCK] {
    let mut block = [0; BLOCK];
    // A longer name or link went into the PAX header before this one.
    let truncated = |bytes: &[u8]| bytes.len().min(NAME_BYTES);
    block[..truncated(name)].copy_from_slice(&name[..truncated(name)]);
    octal(&mut block[MODE], u64::from(mode));
    octal(&mut block[OWNER], 0);
    octal(&mut block[GROUP], 0);
    octal(&mut block[SIZE], size);
    octal(&mut block[MTIME], 0);
    block[KIND] = kind;
    block[LINK.start..LINK.start + truncated(link)].copy_from_slice(&link[..truncated(link)]);
    block[MAGIC].copy_from_slice(b"ustar\0");
    block[VERSION].copy_from_slice(b"00");
    octal(&mut block[DEVICE_MAJOR], 0);
    octal(&mut block[DEVICE_MINOR], 0);
    block[CHECKSUM].fill(b' ');
    let sum = checksum(&block);
    // The checksum is six digits, a NUL, and the space it was summed with.
    octal(&mut block[CHECKSUM.start..CHECKSUM.end - 1], sum);
    block
}

fn checksum(block: &[u8; BLOCK]) -> u64 {
    block.iter().map(|byte| u64::from(*byte)).sum()
}

fn parse_header(block: &[u8; BLOCK]) -> Result<Parsed> {
    let mut summed = *block;
    summed[CHECKSUM].fill(b' ');
    if block[MAGIC] != *b"ustar\0" || parse_octal(&block[CHECKSUM])? != checksum(&summed) {
        return Err(Error::invalid(NOT_CANONICAL));
    }

    let mode = u32::try_from(parse_octal(&block[MODE])?)
        .map_err(|error| Error::invalid(NOT_CANONICAL).with_source(error))?;
    Ok(Parsed {
        mode,
        size: parse_octal(&block[SIZE])?,
        kind: block[KIND],
    })
}

// Writes `value` as zero-padded octal digits followed by a NUL, filling the
// field.
fn octal(field: &mut [u8], value: u64) {
    let digits = field.len() - 1;
    let text = format!("{value:0digits$o}");
    field[..digits].copy_from_slice(&text.as_bytes()[text.len() - digits..]);
    field[digits] = 0;
}

fn parse_octal(field: &[u8]) -> Result<u64> {
    let digits = field.split(|byte| *byte == 0).next().unwrap_or_default();
    str::from_utf8(digits)
        .ok()
        .and_then(|digits| u64::from_str_radix(digits, 8).ok())
        .ok_or_else(|| Error::invalid(NOT_CANONICAL))
}

fn field(bytes: &[u8]) -> &[u8] {
    bytes.split(|byte| *byte == 0).next().unwrap_or_default()
}

// A record is `<length> <key>=<value>\n`, where the length counts its own
// digits.
fn pax_record(key: &str, value: &[u8]) -> Vec<u8> {
    let body = key.len() + value.len() + 3;
    let mut length = body + 1;
    while body + length.to_string().len() != length {
        length = body + length.to_string().len();
    }

    let mut record = format!("{length} {key}=").into_bytes();
    record.extend_from_slice(value);
    record.push(b'\n');
    record
}

type PaxNames = (Option<Vec<u8>>, Option<Vec<u8>>);

fn pax_records(mut records: &[u8]) -> Result<PaxNames> {
    let (mut path, mut link) = (None, None);
    while !records.is_empty() {
        let space = records
            .iter()
            .position(|byte| *byte == b' ')
            .ok_or_else(|| Error::invalid(NOT_CANONICAL))?;
        let length = str::from_utf8(&records[..space])
            .ok()
            .and_then(|length| length.parse::<usize>().ok())
            .filter(|length| *length > space && *length <= records.len())
            .ok_or_else(|| Error::invalid(NOT_CANONICAL))?;
        let record = records[space + 1..length]
            .strip_suffix(b"\n")
            .ok_or_else(|| Error::invalid(NOT_CANONICAL))?;
        let equals = record
            .iter()
            .position(|byte| *byte == b'=')
            .ok_or_else(|| Error::invalid(NOT_CANONICAL))?;
        let value = record[equals + 1..].to_vec();
        match &record[..equals] {
            b"path" => path = Some(value),
            b"linkpath" => link = Some(value),
            _ => return Err(Error::invalid("bundle tar holds an unsupported PAX record")),
        }

        records = &records[length..];
    }
    Ok((path, link))
}

fn padding(length: u64) -> u64 {
    let block = len_u64(BLOCK);
    (block - length % block) % block
}

fn pad(output: &mut impl Write, length: u64) -> Result<()> {
    io::copy(&mut io::repeat(0).take(padding(length)), output)?;
    Ok(())
}

fn skip_padding(input: &mut impl Read, length: u64) -> Result<()> {
    let expected = padding(length);
    if io::copy(&mut input.take(expected), &mut io::sink())? != expected {
        return Err(Error::invalid(NOT_CANONICAL));
    }
    Ok(())
}
