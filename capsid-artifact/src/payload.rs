use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Write as _,
    result,
    str::FromStr,
    time::SystemTime,
};

use capsid_core::{IgnoreNotFound as _, files, units::GIB};
use capsid_error::{Error, Result};
use capsid_host::{Entries, STAGING_GRACE, StateRoot};
use capsid_model::{
    Validate as _,
    function::{Content, KeptPart, MAX_INLINE_BYTES, Part, Payload, Stored},
};
use capsid_protocol::{ContentDigest, DigestError};

const MIN_FREE_BYTES: u64 = GIB;

// Puts an input or result where its record can name it: in the record itself,
// or in a file when it is larger.
pub fn keep(root: &StateRoot, payload: Payload) -> Result<Stored> {
    let Payload {
        format,
        data,
        parts,
    } = payload;
    let content = if !parts.is_empty() {
        for digest in &parts {
            touch(root, digest)?;
        }
        Content::Parts(parts)
    } else if data.len() <= MAX_INLINE_BYTES {
        Content::Inline(data)
    } else {
        let digest = ContentDigest::of(&data);
        write(root, &digest, &data)?;
        Content::File(digest)
    };
    Ok(Stored { format, content })
}

// `None` while this controller doesn't have the file.
pub fn load(root: &StateRoot, stored: &Stored) -> Result<Option<Payload>> {
    let (data, parts) = match &stored.content {
        Content::Inline(data) => (data.clone(), Vec::new()),
        Content::File(digest) => match fs::read(root.payload(digest)).ignore_not_found()? {
            Some(data) => (data, Vec::new()),
            None => return Ok(None),
        },
        Content::Parts(parts) => {
            if !parts.iter().all(|digest| root.payload(digest).is_file()) {
                return Ok(None);
            }
            (Vec::new(), parts.clone())
        }
    };
    Ok(Some(Payload {
        format: stored.format,
        data,
        parts,
    }))
}

pub fn keep_part(root: &StateRoot, part: &Part) -> Result<KeptPart> {
    part.validate()?;
    let digest = ContentDigest::of(&part.data);
    write(root, &digest, &part.data)?;
    Ok(KeptPart { digest })
}

pub fn load_part(root: &StateRoot, stored: &Stored, index: usize) -> Result<Part> {
    let Content::Parts(parts) = &stored.content else {
        return Err(Error::not_found("the value has no parts"));
    };
    let digest = parts
        .get(index)
        .ok_or_else(|| Error::not_found(format!("the value has {} parts", parts.len())))?;
    let data = fs::read(root.payload(digest))
        .ignore_not_found()?
        .ok_or_else(|| Error::busy("this controller doesn't have the part yet"))?;
    Ok(Part { data })
}

// Nothing may name a part yet, so the time before a sweep starts again.
fn touch(root: &StateRoot, digest: &ContentDigest) -> Result<()> {
    let file = File::options()
        .write(true)
        .open(root.payload(digest))
        .ignore_not_found()?
        .ok_or_else(|| {
            Error::conflict(format!(
                "send the part {digest} before the call that names it"
            ))
        })?;
    Ok(file.set_modified(SystemTime::now())?)
}

// Takes a copy of another controller's file.
pub fn receive(root: &StateRoot, digest: &ContentDigest, data: &[u8]) -> Result<()> {
    if ContentDigest::of(data) != *digest {
        return Err(Error::invalid(
            "the content of a call differs from its identity",
        ));
    }
    write(root, digest, data)
}

fn write(root: &StateRoot, digest: &ContentDigest, data: &[u8]) -> Result<()> {
    files::private_directory(&root.payloads())?;
    let path = root.payload(digest);
    if path.is_file() {
        touch(root, digest)?;
    } else {
        // The controller's own records are on this disk too.
        if capsid_host::available_disk_bytes(&root.payloads())? < MIN_FREE_BYTES {
            return Err(Error::quota_exceeded(
                "the controller has no room for the values of calls",
            ));
        }

        files::atomic_write(&path, |file| file.write_all(data))?;
    }
    Ok(())
}

// Removes the files that no call names. A new one gets a while, since it is
// written before its record.
pub fn sweep(root: &StateRoot, referenced: &BTreeSet<ContentDigest>) -> Result<()> {
    if !root.payloads().is_dir() {
        return Ok(());
    }

    for (Hex(digest), path) in capsid_host::named_entries::<Hex>(&root.payloads(), Entries::Skip)? {
        if !referenced.contains(&digest) && capsid_host::older_than(&path, STAGING_GRACE)? {
            fs::remove_file(path).ignore_not_found()?;
        }
    }
    Ok(())
}

struct Hex(ContentDigest);

impl FromStr for Hex {
    type Err = DigestError;

    fn from_str(name: &str) -> result::Result<Self, Self::Err> {
        ContentDigest::from_hex(name).map(Self)
    }
}
