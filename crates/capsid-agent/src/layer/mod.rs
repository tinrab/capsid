use std::{
    collections::HashMap,
    ffi::OsStr,
    fs::{self, File, Metadata},
    io::{self, Read, Write},
    os::unix::{
        ffi::OsStrExt,
        fs::{FileTypeExt, MetadataExt},
    },
    path::Path,
};

use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_guest::{Error, Result};
use rustix::{
    fs::{lgetxattr, llistxattr, major, minor},
    io::Errno,
    path::Arg,
};
use tar::{EntryType, Header};

use crate::{
    conversion::to_usize,
    trust::{Committed, Record, is_copy, is_written},
};

const BLOCK: usize = 512;

const NAME_BYTES: usize = 100;

// The largest user or group ID a ustar header holds in its 7 octal digits;
// a larger one goes in a PAX record.
const OCTAL_ID_MAX: u64 = 0o7_777_777;

const MAX_DEPTH: usize = 256;

// Linux's largest attribute value and list of names. Attributes are read into
// a buffer of this size at once: gVisor's sentry (20261026) panics with
// directfs when asked for the size of one first.
const MAX_ATTRIBUTE_BYTES: usize = bytes_usize(64 * KIB);

const WHITEOUT: &[u8] = b".wh.";

const OPAQUE: &[u8] = b".wh..wh..opq";

// Where the overlay marks an opaque directory: in a VM, and on gVisor, whose
// overlay keeps its marks in `user` attributes.
const OPAQUE_ATTRIBUTES: [&str; 2] = ["trusted.overlay.opaque", "user.overlay.opaque"];

const OVERLAY_ATTRIBUTES: &[u8] = b"user.overlay.";

// Paths the agent writes for each boot, which belong to no image: the
// resolver it configures, the machine ID of a clone, and the mount points of
// its tmpfs and, on gVisor, of its own files.
const SKIPPED: [&[u8]; 4] = [
    b"etc/resolv.conf",
    b"etc/machine-id",
    b"run/capsid",
    b".capsid",
];

// The attributes the layer keeps: what the application set for itself, and
// file capabilities. The overlay's own attributes become whiteouts or are
// dropped.
fn kept(name: &[u8]) -> bool {
    (name.starts_with(b"user.") && !name.starts_with(OVERLAY_ATTRIBUTES))
        || name == b"security.capability"
}

// Writes `upper` as an OCI layer tar: the overlay's whiteouts (character
// devices 0:0) become `.wh.` files, opaque directories get a `.wh..wh..opq`
// entry, and hard links inside `upper` stay links. Entries are in byte
// order and carry no access or change times, so the same tree gives the
// same bytes. What `trust` says the agent added for the gateway stays out.
// Returns the number of entries.
pub(crate) fn write(
    upper: &Path,
    trust: Option<&Record>,
    out: impl Write,
    limit: u64,
) -> Result<usize> {
    let mut layer = Layer {
        trust,
        out,
        limit,
        written: 0,
        entries: 0,
        links: HashMap::new(),
    };
    layer.directory(upper, &[], 0)?;
    // Two zero blocks end the archive.
    layer.emit(&[0; 2 * BLOCK])?;
    layer.out.flush()?;
    Ok(layer.entries)
}

fn opaque(directory: &Path) -> Result<bool> {
    for name in OPAQUE_ATTRIBUTES {
        if attribute(directory, name)?.as_deref() == Some(b"y") {
            return Ok(true);
        }
    }
    Ok(false)
}

struct Layer<'a, W> {
    trust: Option<&'a Record>,

    out: W,

    limit: u64,

    written: u64,

    entries: usize,

    // The first path of each multiply linked file, by device and inode.
    links: HashMap<(u64, u64), Vec<u8>>,
}

struct Entry<'a> {
    kind: EntryType,

    path: &'a [u8],

    metadata: Option<&'a Metadata>,

    size: u64,

    link: Option<&'a [u8]>,

    attributes: Vec<(Vec<u8>, Vec<u8>)>,
}

impl<'a> Entry<'a> {
    fn new(kind: EntryType, path: &'a [u8], metadata: Option<&'a Metadata>) -> Self {
        Self {
            kind,
            path,
            metadata,
            size: 0,
            link: None,
            attributes: Vec::new(),
        }
    }
}

impl<W: Write> Layer<'_, W> {
    fn directory(&mut self, directory: &Path, prefix: &[u8], depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::invalid("the sandbox's files are nested too deeply"));
        }

        let mut names = Vec::new();
        for entry in fs::read_dir(directory)? {
            names.push(entry?.file_name());
        }

        names.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        for name in names {
            let path = directory.join(&name);
            let mut relative = prefix.to_vec();
            relative.extend_from_slice(name.as_bytes());
            self.node(&path, prefix, relative, depth)?;
        }
        Ok(())
    }

    fn node(&mut self, path: &Path, prefix: &[u8], relative: Vec<u8>, depth: usize) -> Result<()> {
        if SKIPPED.contains(&relative.as_slice()) || (self.trust.is_some() && is_written(&relative))
        {
            return Ok(());
        }

        let metadata = fs::symlink_metadata(path)?;
        let file_type = metadata.file_type();
        if file_type.is_dir() {
            let mut directory = relative;
            directory.push(b'/');
            let mut entry = Entry::new(EntryType::Directory, &directory, Some(&metadata));
            entry.attributes = attributes(path)?;
            self.entry(entry, None)?;
            if opaque(path)? {
                let mut marker = directory.clone();
                marker.extend_from_slice(OPAQUE);
                self.entry(Entry::new(EntryType::Regular, &marker, None), None)?;
            }
            return self.directory(path, &directory, depth + 1);
        }

        if file_type.is_char_device() && metadata.rdev() == 0 {
            let name = &relative[prefix.len()..];
            let mut whiteout = prefix.to_vec();
            whiteout.extend_from_slice(WHITEOUT);
            whiteout.extend_from_slice(name);
            return self.entry(Entry::new(EntryType::Regular, &whiteout, None), None);
        }

        if file_type.is_symlink() {
            let target = fs::read_link(path)?;
            if self.trust.is_some() && is_copy(&target) {
                return Ok(());
            }

            let mut entry = Entry::new(EntryType::Symlink, &relative, Some(&metadata));
            entry.link = Some(target.as_os_str().as_bytes());
            return self.entry(entry, None);
        }

        if file_type.is_file() {
            let committed = match self.trust {
                Some(trust) => trust.committed(&relative, path, metadata.len())?,
                None => Committed::Everything,
            };
            if matches!(committed, Committed::Nothing) {
                return Ok(());
            }

            let key = (metadata.dev(), metadata.ino());
            if metadata.nlink() > 1 {
                if let Some(first) = self.links.get(&key).cloned() {
                    let mut entry = Entry::new(EntryType::Link, &relative, Some(&metadata));
                    entry.link = Some(&first);
                    return self.entry(entry, None);
                }

                self.links.insert(key, relative.clone());
            }

            let mut entry = Entry::new(EntryType::Regular, &relative, Some(&metadata));
            entry.attributes = attributes(path)?;
            if let Committed::Without(content) = &committed {
                entry.size = len_u64(content.len());
                return self.entry(entry, Some(&mut content.as_slice()));
            }

            entry.size = metadata.len();
            return self.entry(entry, Some(&mut File::open(path)?));
        }

        let kind = if file_type.is_char_device() {
            EntryType::Char
        } else if file_type.is_block_device() {
            EntryType::Block
        } else if file_type.is_fifo() {
            EntryType::Fifo
        } else {
            // A socket belongs to a running process and means nothing in an image.
            return Ok(());
        };
        self.entry(Entry::new(kind, &relative, Some(&metadata)), None)
    }

    fn entry(&mut self, entry: Entry<'_>, data: Option<&mut dyn Read>) -> Result<()> {
        let mut header = Header::new_ustar();
        header.set_entry_type(entry.kind);
        header.set_size(entry.size);
        let (mode, uid, gid, mtime) = entry.metadata.map_or((0o644, 0, 0, 0), |metadata| {
            (
                metadata.mode() & 0o7777,
                u64::from(metadata.uid()),
                u64::from(metadata.gid()),
                // ustar has no times before 1970; earlier ones become the epoch.
                metadata.mtime().max(0).unsigned_abs(),
            )
        });
        header.set_mode(mode);
        header.set_uid(uid.min(OCTAL_ID_MAX));
        header.set_gid(gid.min(OCTAL_ID_MAX));
        header.set_mtime(mtime);
        if matches!(entry.kind, EntryType::Char | EntryType::Block)
            && let Some(metadata) = entry.metadata
        {
            let device = metadata.rdev();
            header.set_device_major(major(device))?;
            header.set_device_minor(minor(device))?;
        }

        let mut records = Vec::new();
        if entry.path.len() > NAME_BYTES {
            records.push((b"path".to_vec(), entry.path.to_vec()));
        }

        if let Some(link) = entry.link
            && link.len() > NAME_BYTES
        {
            records.push((b"linkpath".to_vec(), link.to_vec()));
        }

        if uid > OCTAL_ID_MAX {
            records.push((b"uid".to_vec(), uid.to_string().into_bytes()));
        }

        if gid > OCTAL_ID_MAX {
            records.push((b"gid".to_vec(), gid.to_string().into_bytes()));
        }

        for (name, value) in entry.attributes {
            let mut key = b"SCHILY.xattr.".to_vec();
            key.extend_from_slice(&name);
            records.push((key, value));
        }

        let ustar = header
            .as_ustar_mut()
            .ok_or_else(|| Error::internal("a ustar header has no ustar fields"))?;
        truncate_into(&mut ustar.name, entry.path);
        if let Some(link) = entry.link {
            truncate_into(&mut ustar.linkname, link);
        }

        header.set_cksum();

        if !records.is_empty() {
            self.extended(entry.path, &records)?;
        }

        self.emit(header.as_bytes())?;
        if let Some(data) = data {
            let copied = io::copy(&mut data.take(entry.size), &mut Counted(self))?;
            if copied != entry.size {
                return Err(Error::conflict(
                    "a file changed size while it was committed",
                ));
            }

            self.pad()?;
        }

        self.entries += 1;
        Ok(())
    }

    // A PAX extended header that the next entry's fields defer to.
    fn extended(&mut self, path: &[u8], records: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        let mut body = Vec::new();
        for (key, value) in records {
            body.extend_from_slice(&pax_record(key, value));
        }

        let mut header = Header::new_ustar();
        header.set_entry_type(EntryType::XHeader);
        header.set_size(len_u64(body.len()));
        header.set_mode(0o644);
        let ustar = header
            .as_ustar_mut()
            .ok_or_else(|| Error::internal("a ustar header has no ustar fields"))?;
        truncate_into(&mut ustar.name, path);
        header.set_cksum();
        self.emit(header.as_bytes())?;
        self.emit(&body)?;
        self.pad()
    }

    fn emit(&mut self, bytes: &[u8]) -> Result<()> {
        self.written = self
            .written
            .checked_add(len_u64(bytes.len()))
            .filter(|written| *written <= self.limit)
            .ok_or_else(|| Error::invalid("the sandbox's changes exceed the largest layer"))?;
        self.out.write_all(bytes)?;
        Ok(())
    }

    // Pads with zeros to the next block.
    fn pad(&mut self) -> Result<()> {
        let used = to_usize(self.written % len_u64(BLOCK), "layer block offset")?;
        self.emit(&vec![0; (BLOCK - used) % BLOCK])
    }
}

// Counts file data through `emit`, so the size limit covers it too.
struct Counted<'a, 'b, W: Write>(&'a mut Layer<'b, W>);

impl<W: Write> Write for Counted<'_, '_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .emit(bytes)
            .map(|()| bytes.len())
            .map_err(|error| match error {
                Error::Io(error) => error,
                error => io::Error::new(io::ErrorKind::FileTooLarge, error),
            })
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.out.flush()
    }
}

fn truncate_into(field: &mut [u8], value: &[u8]) {
    let length = value.len().min(field.len());
    field[..length].copy_from_slice(&value[..length]);
}

// One `LENGTH key=value\n` record, whose length counts its own digits.
fn pax_record(key: &[u8], value: &[u8]) -> Vec<u8> {
    let rest = key.len() + value.len() + 3;
    let mut length = rest + 1;
    while length != rest + length.to_string().len() {
        length = rest + length.to_string().len();
    }

    let mut record = length.to_string().into_bytes();
    record.push(b' ');
    record.extend_from_slice(key);
    record.push(b'=');
    record.extend_from_slice(value);
    record.push(b'\n');
    record
}

fn attributes(path: &Path) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut names = vec![0; MAX_ATTRIBUTE_BYTES];
    let size = match llistxattr(path, &mut names[..]) {
        Ok(size) => size,
        Err(Errno::NOTSUP) => return Ok(Vec::new()),
        Err(error) => return Err(io::Error::from(error).into()),
    };
    names.truncate(size);
    let mut kept_attributes = Vec::new();
    for name in names.split(|byte| *byte == 0).filter(|name| kept(name)) {
        let name = OsStr::from_bytes(name);
        if let Some(value) = attribute(path, name)? {
            kept_attributes.push((name.as_bytes().to_vec(), value));
        }
    }

    kept_attributes.sort();
    Ok(kept_attributes)
}

fn attribute(path: &Path, name: impl Arg + Copy) -> Result<Option<Vec<u8>>> {
    let mut value = vec![0; MAX_ATTRIBUTE_BYTES];
    let size = match lgetxattr(path, name, &mut value[..]) {
        Ok(size) => size,
        Err(Errno::NODATA | Errno::NOTSUP) => return Ok(None),
        Err(error) => return Err(io::Error::from(error).into()),
    };
    value.truncate(size);
    Ok(Some(value))
}
