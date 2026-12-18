// The Nix archive (`protocols/nix-archive/index.md`): length-prefixed strings
// padded to 8 bytes, a tree of regular files, symlinks, and directories whose
// entries come sorted by name.

use std::io::{self, Read, Write};

use capsid_core::len_u64;
use lzma_rust2::XzReader;
use ruzstd::decoding::StreamingDecoder;
use tar::{Builder, EntryType, Header};

use crate::{Error, Result};

const MAGIC: &[u8] = b"nix-archive-1";

// The longest string other than a file's contents: a name or a link target.
const MAX_TOKEN_BYTES: usize = 4096;

const MAX_DEPTH: usize = 256;

const STORE_DIRECTORIES: [&str; 2] = ["nix", "nix/store"];

const STORE_DIRECTORY_MODE: u32 = 0o755;

// What a NAR's tree becomes. Paths are relative to the root, which is "".
pub trait Sink {
    fn directory(&mut self, path: &str) -> Result<()>;

    // `contents` holds exactly `size` bytes.
    fn file(
        &mut self,
        path: &str,
        executable: bool,
        size: u64,
        contents: &mut dyn Read,
    ) -> Result<()>;

    fn symlink(&mut self, path: &str, target: &str) -> Result<()>;
}

// Reads a whole NAR into `sink`, refusing what the format refuses, and
// anything after its end.
pub fn read(source: impl Read, sink: &mut impl Sink) -> Result<()> {
    let mut reader = Reader { source };
    reader.expect(MAGIC)?;
    reader.object("", 0, sink)?;
    let mut rest = [0; 1];
    if reader.source.read(&mut rest)? != 0 {
        return Err(Error::invalid("the archive goes on after its end"));
    }
    Ok(())
}

// The reader of a cache's compressed archive.
pub fn decompress<'a>(compression: &str, source: impl Read + 'a) -> Result<Box<dyn Read + 'a>> {
    match compression {
        "none" => Ok(Box::new(source)),
        "xz" => Ok(Box::new(XzReader::new(source, true))),
        "zstd" => Ok(Box::new(StreamingDecoder::new(source).map_err(
            |error| Error::invalid(format!("the zstd archive: {error}")),
        )?)),
        other => Err(Error::invalid(format!(
            "compression {other} is not supported; caches that serve xz or zstd are"
        ))),
    }
}

struct Reader<R> {
    source: R,
}

impl<R: Read> Reader<R> {
    fn length(&mut self) -> Result<u64> {
        let mut bytes = [0; 8];
        self.source.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn padding(&mut self, length: u64) -> Result<()> {
        let [pad, ..] = ((8 - length % 8) % 8).to_le_bytes();
        let pad = usize::from(pad);
        let mut zeros = [0; 8];
        self.source.read_exact(&mut zeros[..pad])?;
        if zeros.iter().any(|&byte| byte != 0) {
            return Err(Error::invalid("the archive's padding is not zero"));
        }
        Ok(())
    }

    fn token(&mut self) -> Result<Vec<u8>> {
        let length = self.length()?;
        if length > len_u64(MAX_TOKEN_BYTES) {
            return Err(Error::invalid(format!(
                "a string of {length} bytes where at most {MAX_TOKEN_BYTES} fit"
            )));
        }

        let size = usize::try_from(length)
            .map_err(|error| Error::out_of_range("a string's length").with_source(error))?;
        let mut bytes = vec![0; size];
        self.source.read_exact(&mut bytes)?;
        self.padding(length)?;
        Ok(bytes)
    }

    fn expect(&mut self, wanted: &[u8]) -> Result<()> {
        let found = self.token()?;
        if found != wanted {
            return Err(Error::invalid(format!(
                "expected {:?} in the archive, found {:?}",
                String::from_utf8_lossy(wanted),
                String::from_utf8_lossy(&found)
            )));
        }
        Ok(())
    }

    fn text(&mut self) -> Result<String> {
        // no-slop-allow: no-discarded-error -- the bytes are the name, which the message is about
        String::from_utf8(self.token()?)
            .map_err(|_| Error::invalid("a name or a link target is not UTF-8"))
    }

    fn object(&mut self, path: &str, depth: usize, sink: &mut impl Sink) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(Error::invalid("the archive nests too deep"));
        }

        self.expect(b"(")?;
        self.expect(b"type")?;
        match self.token()?.as_slice() {
            b"regular" => {
                let mut tag = self.token()?;
                let executable = tag == b"executable";
                if executable {
                    self.expect(b"")?;
                    tag = self.token()?;
                }

                if tag != b"contents" {
                    return Err(Error::invalid("a regular file without contents"));
                }

                let size = self.length()?;
                let mut contents = (&mut self.source).take(size);
                sink.file(path, executable, size, &mut contents)?;
                // What the sink left unread still belongs to the file.
                io::copy(&mut contents, &mut io::sink())?;
                if contents.limit() != 0 {
                    return Err(Error::invalid("the archive ends inside a file"));
                }

                self.padding(size)?;
            }
            b"symlink" => {
                self.expect(b"target")?;
                let target = self.text()?;
                if target.is_empty() || target.contains('\0') {
                    return Err(Error::invalid(format!("{path:?} links to nothing")));
                }

                sink.symlink(path, &target)?;
            }
            b"directory" => {
                sink.directory(path)?;
                let mut previous: Option<String> = None;
                loop {
                    match self.token()?.as_slice() {
                        b")" => return Ok(()),
                        b"entry" => {}
                        _ => return Err(Error::invalid("expected an entry in a directory")),
                    }

                    self.expect(b"(")?;
                    self.expect(b"name")?;
                    let name = self.text()?;
                    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\0'])
                    {
                        return Err(Error::invalid(format!("an entry named {name:?}")));
                    }

                    if previous.as_ref().is_some_and(|previous| *previous >= name) {
                        return Err(Error::invalid(format!(
                            "entry {name:?} is out of order or repeated"
                        )));
                    }

                    self.expect(b"node")?;
                    let child = if path.is_empty() {
                        name.clone()
                    } else {
                        format!("{path}/{name}")
                    };
                    self.object(&child, depth + 1, sink)?;
                    self.expect(b")")?;
                    previous = Some(name);
                }
            }
            other => {
                return Err(Error::invalid(format!(
                    "an object of type {:?}",
                    String::from_utf8_lossy(other)
                )));
            }
        }
        self.expect(b")")
    }
}

// Writes a NAR's tree under `prefix` in a tar, as Nix leaves the store:
// owned by root, read-only, with the modification time 1.
pub struct TarSink<'a, W: Write> {
    builder: &'a mut Builder<W>,

    prefix: String,
}

impl<'a, W: Write> TarSink<'a, W> {
    pub fn new(builder: &'a mut Builder<W>, prefix: &str) -> Self {
        Self {
            builder,
            prefix: prefix.trim_end_matches('/').to_owned(),
        }
    }

    fn path(&self, path: &str) -> String {
        if path.is_empty() {
            self.prefix.clone()
        } else {
            format!("{}/{path}", self.prefix)
        }
    }
}

fn header(kind: EntryType, mode: u32, size: u64) -> Header {
    let mut header = Header::new_gnu();
    header.set_entry_type(kind);
    header.set_mode(mode);
    header.set_size(size);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(1);
    header
}

// The `nix` and `nix/store` directories that a tar of `TarSink` entries
// under `nix/store/` starts with.
pub fn write_store_directories<W: Write>(builder: &mut Builder<W>) -> Result<()> {
    for directory in STORE_DIRECTORIES {
        let mut header = header(EntryType::Directory, STORE_DIRECTORY_MODE, 0);
        builder.append_data(&mut header, directory, io::empty())?;
    }
    Ok(())
}

impl<W: Write> Sink for TarSink<'_, W> {
    fn directory(&mut self, path: &str) -> Result<()> {
        let mut header = header(EntryType::Directory, 0o555, 0);
        let path = self.path(path);
        self.builder.append_data(&mut header, path, io::empty())?;
        Ok(())
    }

    fn file(
        &mut self,
        path: &str,
        executable: bool,
        size: u64,
        contents: &mut dyn Read,
    ) -> Result<()> {
        let mode = if executable { 0o555 } else { 0o444 };
        let mut header = header(EntryType::Regular, mode, size);
        let path = self.path(path);
        self.builder.append_data(&mut header, path, contents)?;
        Ok(())
    }

    fn symlink(&mut self, path: &str, target: &str) -> Result<()> {
        let mut header = header(EntryType::Symlink, 0o777, 0);
        let path = self.path(path);
        self.builder.append_link(&mut header, path, target)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
