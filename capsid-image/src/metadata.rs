use std::{io, str};

use capsid_core::units::SECOND_NANOS;
use tar::{EntryType, Header};

use crate::{
    Error, Result,
    archive::{Entry, decimal},
    conversion::to_u32,
};

const MIN_TIME_NS: i128 = -2_147_483_648_000_000_000;

// umoci's Lutimes converts through time.Time.UnixNano. Later instants wrap.
const MAX_TIME_NS: i128 = i64::MAX as i128;

pub(crate) fn validate(entry: &Entry<'_>) -> Result<()> {
    entry_type(entry.header.entry_type())?;
    ownership(&entry.header)?;
    let mut mtime_override = false;
    let mut atime_override = false;
    for extension in &entry.pax {
        let key = str::from_utf8(extension.key).map_err(|error| {
            Error::invalid("OCI PAX metadata key is not UTF-8").with_source(error)
        })?;
        pax_key(key, extension.value)?;
        mtime_override |= key == "mtime";
        atime_override |= key == "atime";
    }

    if !mtime_override {
        let header = &entry.header;
        header_timestamp(&header.as_old().mtime, header.mtime())?;
    }

    if !atime_override && let Some(header) = entry.header.as_gnu() {
        header_timestamp(&header.atime, header.atime())?;
    }
    Ok(())
}

fn entry_type(kind: EntryType) -> Result<()> {
    match kind {
        EntryType::Regular
        | EntryType::Directory
        | EntryType::Link
        | EntryType::Symlink
        | EntryType::Char
        | EntryType::Block
        | EntryType::Fifo => Ok(()),
        kind => Err(Error::invalid(format!(
            "unsupported OCI filesystem entry type 0x{:02x}",
            kind.as_byte()
        ))),
    }
}

fn ownership(header: &Header) -> Result<()> {
    for (raw, value) in [
        (&header.as_old().uid[..], header.uid()),
        (&header.as_old().gid[..], header.gid()),
    ] {
        if header_number(raw, value)? >= u64::from(u32::MAX) {
            return Err(Error::invalid(
                "OCI ownership exceeds supported Linux UID/GID range",
            ));
        }
    }
    Ok(())
}

fn pax_key(key: &str, value: &[u8]) -> Result<()> {
    match key {
        "mtime" | "atime" => timestamp(value),
        "uid" | "gid" => {
            if decimal(value)? >= u64::from(u32::MAX) {
                return Err(Error::invalid(
                    "OCI ownership exceeds supported Linux UID/GID range",
                ));
            }
            Ok(())
        }
        "size" => decimal(value).map(drop),
        // Numeric IDs control ownership; names are advisory. Linux
        // cannot restore the source inode's change time.
        "path" | "linkpath" | "uname" | "gname" | "ctime" | "comment" | "charset"
        | "hdrcharset" => Ok(()),
        _ => xattr(key, value),
    }
}

fn xattr(key: &str, value: &[u8]) -> Result<()> {
    let name = key
        .strip_prefix("SCHILY.xattr.")
        .ok_or_else(|| unsupported(key))?;
    if name.len() > 255 || name.contains('\0') {
        return Err(Error::invalid("invalid OCI extended attribute name"));
    }
    match name {
        "system.posix_acl_access" | "system.posix_acl_default" => Ok(()),
        "security.capability" => {
            if value.len() != 20 || !matches!(&value[..4], [0 | 1, 0, 0, 2]) {
                return Err(Error::invalid(
                    "unsupported OCI file capability encoding; require Linux revision 2",
                ));
            }
            Ok(())
        }
        _ if name
            .strip_prefix("user.")
            .is_some_and(|name| !name.is_empty()) =>
        {
            Ok(())
        }
        _ => Err(unsupported(key)),
    }
}

fn header_timestamp(raw: &[u8; 12], parsed: io::Result<u64>) -> Result<()> {
    let seconds = if raw[0] & 0x80 != 0 {
        // GNU timestamps use signed base-256. Header::mtime returns u64 and
        // cannot distinguish a negative timestamp from unsigned overflow.
        let mut value = i128::from(raw[0] & 0x7f);
        for &byte in &raw[1..] {
            value = (value << 8) | i128::from(byte);
        }

        if raw[0] & 0x40 != 0 {
            value -= 1_i128 << 95;
        }
        value
    } else {
        i128::from(header_number(raw, parsed)?)
    };
    time_range(seconds * i128::from(SECOND_NANOS))
}

fn header_number(raw: &[u8], parsed: io::Result<u64>) -> Result<u64> {
    // Go archive/tar treats an empty numeric field as zero. Preserve that
    // accepted encoding without accepting malformed nonempty numeric fields.
    if raw.iter().all(|&byte| byte == 0 || byte == b' ') {
        Ok(0)
    } else {
        parsed.map_err(Error::input)
    }
}

fn unsupported(key: &str) -> Error {
    Error::invalid(format!(
        "unsupported OCI filesystem metadata: {}",
        key.escape_debug().take(128).collect::<String>()
    ))
}

fn timestamp(value: &[u8]) -> Result<()> {
    let value = str::from_utf8(value)
        .map_err(|error| Error::invalid("invalid OCI PAX timestamp").with_source(error))?;
    let (seconds, fraction) = value.split_once('.').unwrap_or((value, ""));
    let negative = seconds.starts_with('-');
    let magnitude = seconds.strip_prefix(['-', '+']).unwrap_or(seconds);
    let seconds = decimal(magnitude.as_bytes())?;
    if !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::invalid("invalid OCI PAX timestamp fraction"));
    }

    if fraction
        .as_bytes()
        .get(9..)
        .is_some_and(|tail| tail.iter().any(|&byte| byte != b'0'))
    {
        return Err(Error::invalid(
            "unsupported OCI timestamp precision; require exact nanoseconds",
        ));
    }

    let digits = &fraction[..fraction.len().min(9)];
    let nanoseconds = if digits.is_empty() {
        0
    } else {
        decimal(digits.as_bytes())?
    };
    let magnitude = i128::from(seconds) * i128::from(SECOND_NANOS)
        + i128::from(nanoseconds) * 10_i128.pow(to_u32(9 - digits.len(), "timestamp precision")?);
    time_range(if negative { -magnitude } else { magnitude })
}

fn time_range(nanoseconds: i128) -> Result<()> {
    if !(MIN_TIME_NS..=MAX_TIME_NS).contains(&nanoseconds) {
        return Err(Error::invalid(
            "unsupported OCI timestamp range; require -2147483648 through 9223372036.854775807 seconds",
        ));
    }
    Ok(())
}
