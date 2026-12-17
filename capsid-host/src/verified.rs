use std::{
    fs::{File, Metadata},
    os::unix::fs::MetadataExt,
};

use capsid_protocol::ContentDigest;
use rustix::fs::{XattrFlags, fgetxattr, fsetxattr};

// A file checked against its digest keeps a record of the check in an
// attribute, with its inode and what a write changes: its size and
// modification time. A later check of the unchanged file reads none of it.
// Linking the file into a jail or setting the attribute changes only its
// change time, which the record leaves out.
const ATTRIBUTE: &str = "user.capsid.verified";

// The longest record: a SHA-256 in hex and four numbers.
const RECORD_BYTES: usize = 160;

fn record(metadata: &Metadata, digest: &ContentDigest) -> String {
    format!(
        "{} {} {} {} {}",
        digest.hex(),
        metadata.ino(),
        metadata.len(),
        metadata.mtime(),
        metadata.mtime_nsec()
    )
}

// Whether `file`, as `metadata` describes it now, was checked to have `digest`.
pub fn is_verified(file: &File, metadata: &Metadata, digest: &ContentDigest) -> bool {
    let mut buffer = [0; RECORD_BYTES];
    fgetxattr(file, ATTRIBUTE, &mut buffer[..])
        .is_ok_and(|length| buffer.get(..length) == Some(record(metadata, digest).as_bytes()))
}

// Records that `file` has `digest`, as it was when `before` was read; a file
// written since keeps no record. Read-only filesystems and ones without user
// attributes keep none either, and the next check reads the file again.
pub fn record_verified(file: &File, before: &Metadata, digest: &ContentDigest) {
    let Ok(now) = file.metadata() else {
        return;
    };
    let expected = record(before, digest);
    if record(&now, digest) == expected {
        let _unrecorded = fsetxattr(file, ATTRIBUTE, expected.as_bytes(), XattrFlags::empty());
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, io::Write};

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_record_holds_until_the_file_is_written() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("image");
        fs::write(&path, b"disk")?;
        let digest = ContentDigest::of(b"disk");
        let file = File::open(&path)?;
        let before = file.metadata()?;
        record_verified(&file, &before, &digest);
        // A filesystem without user attributes keeps no record at all.
        if !is_verified(&file, &file.metadata()?, &digest) {
            return Ok(());
        }

        assert!(!is_verified(
            &file,
            &file.metadata()?,
            &ContentDigest::of(b"other")
        ));
        fs::hard_link(&path, directory.path().join("linked"))?;
        assert!(is_verified(&file, &file.metadata()?, &digest));

        fs::OpenOptions::new()
            .append(true)
            .open(&path)?
            .write_all(b"!")?;
        assert!(!is_verified(&file, &file.metadata()?, &digest));
        Ok(())
    }
}
