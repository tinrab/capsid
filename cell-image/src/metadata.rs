//! Supported filesystem metadata at the OCI layer boundary.

use std::{
    collections::BTreeSet,
    io::{self, Read},
};

use crate::layout::{ImageError, input_error, invalid};

// Matches Go archive/tar's special-header ceiling and bounds allocation before
// the Rust parser reads a PAX or GNU extension body.
pub(crate) const MAX_HEADER_BYTES: u64 = 1024 * 1024;
const MIN_TIME_NS: i128 = -2_147_483_648_000_000_000;
// umoci's Lutimes converts through time.Time.UnixNano. Later instants wrap.
const MAX_TIME_NS: i128 = i64::MAX as i128;

pub(crate) fn validate<R: Read>(entry: &mut tar::Entry<'_, R>) -> Result<(), ImageError> {
    match entry.header().entry_type() {
        tar::EntryType::Regular
        | tar::EntryType::Directory
        | tar::EntryType::Link
        | tar::EntryType::Symlink
        | tar::EntryType::Char
        | tar::EntryType::Block
        | tar::EntryType::Fifo => {}
        kind => {
            return Err(invalid(format!(
                "unsupported OCI filesystem entry type 0x{:02x}",
                kind.as_byte()
            )));
        }
    }
    let header = entry.header();
    for (raw, value) in [
        (&header.as_old().uid[..], header.uid()),
        (&header.as_old().gid[..], header.gid()),
    ] {
        if header_number(raw, value)? >= u64::from(u32::MAX) {
            return Err(invalid(
                "OCI ownership exceeds supported Linux UID/GID range",
            ));
        }
    }
    let mut mtime_override = false;
    let mut atime_override = false;
    let mut keys = BTreeSet::new();
    if let Some(extensions) = entry.pax_extensions().map_err(input_error)? {
        for extension in extensions {
            let extension = extension.map_err(input_error)?;
            let key = extension
                .key()
                .map_err(|_| invalid("OCI PAX metadata key is not UTF-8"))?;
            if !keys.insert(key) {
                return Err(invalid("duplicate OCI PAX metadata key"));
            }
            let value = extension.value_bytes();
            match key {
                "mtime" | "atime" => {
                    timestamp(value)?;
                    mtime_override |= key == "mtime";
                    atime_override |= key == "atime";
                }
                "uid" | "gid" => {
                    if decimal(value)? >= u64::from(u32::MAX) {
                        return Err(invalid(
                            "OCI ownership exceeds supported Linux UID/GID range",
                        ));
                    }
                }
                "size" => {
                    decimal(value)?;
                }
                // Numeric IDs control ownership; names are advisory. Linux
                // cannot restore the source inode's change time.
                "path" | "linkpath" | "uname" | "gname" | "ctime" | "comment" | "charset"
                | "hdrcharset" => {}
                _ => {
                    let name = key
                        .strip_prefix("SCHILY.xattr.")
                        .ok_or_else(|| unsupported(key))?;
                    if name.len() > 255 || name.contains('\0') {
                        return Err(invalid("invalid OCI extended attribute name"));
                    }
                    match name {
                        "system.posix_acl_access" | "system.posix_acl_default" => {}
                        "security.capability" => {
                            if value.len() != 20 || !matches!(&value[..4], [0 | 1, 0, 0, 2]) {
                                return Err(invalid(
                                    "unsupported OCI file capability encoding; require Linux revision 2",
                                ));
                            }
                        }
                        _ if name
                            .strip_prefix("user.")
                            .is_some_and(|name| !name.is_empty()) => {}
                        _ => return Err(unsupported(key)),
                    }
                }
            }
        }
    }
    if !mtime_override {
        let header = entry.header();
        header_timestamp(&header.as_old().mtime, header.mtime())?;
    }
    if !atime_override && let Some(header) = entry.header().as_gnu() {
        header_timestamp(&header.atime, header.atime())?;
    }
    Ok(())
}

fn header_timestamp(raw: &[u8; 12], parsed: io::Result<u64>) -> Result<(), ImageError> {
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
    time_range(seconds * 1_000_000_000)
}

fn header_number(raw: &[u8], parsed: io::Result<u64>) -> Result<u64, ImageError> {
    // Go archive/tar treats an empty numeric field as zero. Preserve that
    // accepted encoding without accepting malformed nonempty numeric fields.
    if raw.iter().all(|&byte| byte == 0 || byte == b' ') {
        Ok(0)
    } else {
        parsed.map_err(input_error)
    }
}

fn unsupported(key: &str) -> ImageError {
    invalid(format!(
        "unsupported OCI filesystem metadata: {}",
        key.escape_debug().take(128).collect::<String>()
    ))
}

fn decimal(value: &[u8]) -> Result<u64, ImageError> {
    let value =
        std::str::from_utf8(value).map_err(|_| invalid("invalid numeric OCI PAX metadata"))?;
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid("invalid numeric OCI PAX metadata"));
    }
    value
        .parse()
        .map_err(|_| invalid("numeric OCI PAX metadata overflows"))
}

fn timestamp(value: &[u8]) -> Result<(), ImageError> {
    let value = std::str::from_utf8(value).map_err(|_| invalid("invalid OCI PAX timestamp"))?;
    let (seconds, fraction) = value.split_once('.').unwrap_or((value, ""));
    let negative = seconds.starts_with('-');
    let magnitude = seconds.strip_prefix(['-', '+']).unwrap_or(seconds);
    let seconds = decimal(magnitude.as_bytes())?;
    if !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid("invalid OCI PAX timestamp fraction"));
    }
    if fraction
        .as_bytes()
        .get(9..)
        .is_some_and(|tail| tail.iter().any(|&byte| byte != b'0'))
    {
        return Err(invalid(
            "unsupported OCI timestamp precision; require exact nanoseconds",
        ));
    }
    let digits = &fraction[..fraction.len().min(9)];
    let nanoseconds = if digits.is_empty() {
        0
    } else {
        decimal(digits.as_bytes())?
    };
    let magnitude = i128::from(seconds) * 1_000_000_000
        + i128::from(nanoseconds) * 10_i128.pow(9 - digits.len() as u32);
    time_range(if negative { -magnitude } else { magnitude })
}

fn time_range(nanoseconds: i128) -> Result<(), ImageError> {
    if !(MIN_TIME_NS..=MAX_TIME_NS).contains(&nanoseconds) {
        return Err(invalid(
            "unsupported OCI timestamp range; require -2147483648 through 9223372036.854775807 seconds",
        ));
    }
    Ok(())
}
