use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Write as _,
    result,
    str::FromStr,
    time::SystemTime,
};

use capsid_core::{IgnoreNotFound as _, files};
use capsid_error::{Error, Result};
use capsid_host::{Entries, STAGING_GRACE, StateRoot};
use capsid_model::function::{Content, MAX_INLINE_BYTES, Payload, Stored};
use capsid_protocol::{ContentDigest, DigestError};

// Puts an input or result where its record can name it: in the record itself,
// or in a file when it is larger.
pub fn keep(root: &StateRoot, payload: Payload) -> Result<Stored> {
    let Payload { format, data } = payload;
    let content = if data.len() <= MAX_INLINE_BYTES {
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
    let data = match &stored.content {
        Content::Inline(data) => data.clone(),
        Content::File(digest) => match fs::read(root.payload(digest)).ignore_not_found()? {
            Some(data) => data,
            None => return Ok(None),
        },
    };
    Ok(Some(Payload {
        format: stored.format,
        data,
    }))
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
        // Nothing may name it yet, so the time before a sweep starts again.
        File::options()
            .write(true)
            .open(&path)?
            .set_modified(SystemTime::now())?;
    } else {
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
