//! Streaming archive framing for Cell's supported OCI inputs.
//!
//! Fixed headers and writers come from the published `tar` crate. Extension
//! records stay here so binary values and allocation bounds do not depend on
//! that crate's high-level archive iterator. Filesystem extraction belongs to
//! umoci in the builder guest.

use std::{
    borrow::Cow,
    collections::BTreeSet,
    io::{self, Read},
};

use crate::layout::{ImageError, input_error, invalid};

pub(crate) const MAX_HEADER_BYTES: u64 = 1024 * 1024;
const BLOCK: u64 = 512;

pub(crate) struct Pax<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
}

pub(crate) struct Entry<'a> {
    pub header: tar::Header,
    pub size: u64,
    pub path: Cow<'a, [u8]>,
    pub pax: Vec<Pax<'a>>,
}

#[derive(Default)]
struct Pending {
    pax: Option<Vec<u8>>,
    name: Option<Vec<u8>>,
    link: Option<Vec<u8>>,
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.pax.is_none() && self.name.is_none() && self.link.is_none()
    }
}

/// Visit each member with a bounded body reader. No I/O happens in Drop, and
/// callbacks cannot consume the next member's bytes. Unread bodies are drained.
pub(crate) fn visit(
    source: &mut impl Read,
    mut member: impl FnMut(&Entry<'_>, &mut dyn Read) -> Result<(), ImageError>,
) -> Result<(), ImageError> {
    let mut pending = Pending::default();
    let mut offset = 0_u64;
    loop {
        let mut header = tar::Header::new_old();
        let present = read_header(source, header.as_mut_bytes())?;
        if !present || header.as_bytes().iter().all(|&byte| byte == 0) {
            return if pending.is_empty() {
                Ok(())
            } else {
                Err(invalid("tar extensions have no following member"))
            };
        }
        let checksum: u32 = header.as_bytes()[..148]
            .iter()
            .chain(&header.as_bytes()[156..])
            .map(|&byte| u32::from(byte))
            .sum::<u32>()
            + 8 * 32;
        if checksum != header.cksum().map_err(input_error)? {
            return Err(invalid("archive header checksum mismatch"));
        }
        let kind = header.entry_type();
        let extension = matches!(kind.as_byte(), b'x' | b'g' | b'L' | b'K');
        let mut size = header.entry_size().map_err(input_error)?;
        if extension && size > MAX_HEADER_BYTES {
            return Err(invalid("tar extension header exceeds metadata byte limit"));
        }
        let recognized = header.as_ustar().is_some() || header.as_gnu().is_some();
        let slot = if recognized {
            match kind.as_byte() {
                b'x' => Some(&mut pending.pax),
                b'L' => Some(&mut pending.name),
                b'K' => Some(&mut pending.link),
                _ => None,
            }
        } else {
            None
        };
        if let Some(slot) = slot {
            if slot.is_some() {
                return Err(invalid("duplicate tar extension header"));
            }
            // The ceiling is checked before allocating or reading the payload.
            let mut bytes = vec![0; size as usize];
            source.read_exact(&mut bytes).map_err(input_error)?;
            drain(source, (BLOCK - size % BLOCK) % BLOCK)?;
            offset = next_offset(offset, size)?;
            *slot = Some(bytes);
            continue;
        }

        let pax = parse_pax(pending.pax.as_deref().unwrap_or_default())?;
        if !extension {
            for record in &pax {
                match record.key {
                    b"size" => size = decimal(record.value)?,
                    b"uid" => header.set_uid(decimal(record.value)?),
                    b"gid" => header.set_gid(decimal(record.value)?),
                    _ => {}
                }
            }
        }
        offset = next_offset(offset, size)?;
        let path = pending
            .name
            .as_deref()
            .map(|name| name.strip_suffix(&[0]).unwrap_or(name))
            .or_else(|| pax.iter().find(|p| p.key == b"path").map(|p| p.value))
            .map(Cow::Borrowed)
            .unwrap_or_else(|| header.path_bytes().into_owned().into());
        let entry = Entry {
            header,
            size,
            path,
            pax,
        };
        let mut body = (&mut *source).take(size);
        member(&entry, &mut body)?;
        let remaining = body.limit();
        drain(&mut body, remaining)?;
        drain(source, (BLOCK - size % BLOCK) % BLOCK)?;
        pending = Pending::default();
    }
}

fn next_offset(offset: u64, size: u64) -> Result<u64, ImageError> {
    let padded = size
        .checked_add(BLOCK - 1)
        .map(|value| value / BLOCK * BLOCK);
    offset
        .checked_add(BLOCK)
        .and_then(|offset| offset.checked_add(padded?))
        .ok_or_else(|| invalid("tar size overflow"))
}

fn read_header(source: &mut impl Read, bytes: &mut [u8; 512]) -> Result<bool, ImageError> {
    loop {
        match source.read(&mut bytes[..1]) {
            Ok(0) => return Ok(false),
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(input_error(error)),
        }
    }
    source.read_exact(&mut bytes[1..]).map_err(input_error)?;
    Ok(true)
}

fn drain(source: &mut impl Read, size: u64) -> Result<(), ImageError> {
    let copied = io::copy(&mut source.take(size), &mut io::sink()).map_err(input_error)?;
    if copied != size {
        return Err(invalid("truncated tar member or padding"));
    }
    Ok(())
}

pub(crate) fn decimal(value: &[u8]) -> Result<u64, ImageError> {
    let value =
        std::str::from_utf8(value).map_err(|_| invalid("invalid numeric OCI PAX metadata"))?;
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid("invalid numeric OCI PAX metadata"));
    }
    value
        .parse()
        .map_err(|_| invalid("numeric OCI PAX metadata overflows"))
}

fn parse_pax(mut bytes: &[u8]) -> Result<Vec<Pax<'_>>, ImageError> {
    let mut records = Vec::new();
    let mut keys = BTreeSet::new();
    while !bytes.is_empty() {
        let malformed = || invalid("malformed pax extension");
        let space = bytes
            .iter()
            .position(|&byte| byte == b' ')
            .ok_or_else(malformed)?;
        let digits = &bytes[..space];
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return Err(malformed());
        }
        let length = digits
            .iter()
            .try_fold(0_usize, |length, digit| {
                length
                    .checked_mul(10)?
                    .checked_add(usize::from(digit - b'0'))
            })
            .ok_or_else(malformed)?;
        let record = bytes
            .get(..length)
            .and_then(|r| r.strip_suffix(b"\n"))
            .ok_or_else(malformed)?;
        let pair = record.get(space + 1..).ok_or_else(malformed)?;
        let equals = pair
            .iter()
            .position(|&byte| byte == b'=')
            .ok_or_else(malformed)?;
        let key = &pair[..equals];
        if key.is_empty() || key.contains(&0) {
            return Err(malformed());
        }
        if !keys.insert(key) {
            return Err(invalid("duplicate OCI PAX metadata key"));
        }
        records.push(Pax {
            key,
            value: &pair[equals + 1..],
        });
        bytes = &bytes[length..];
    }
    Ok(records)
}

#[cfg(test)]
#[path = "archive_tests.rs"]
mod tests;
