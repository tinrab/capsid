use std::{
    io::{self, Read, Write},
    path::Path,
};

use capsid_core::{encoding, len_u64, truncate};
use capsid_protocol::{
    ContentDigest, HashingReader, HashingWriter, VERSION, read_frame, write_frame,
};
use serde::{Deserialize, Serialize};

use crate::{
    Entry, Error, MAX_ENTRIES, MAX_METADATA, MAX_PATH, Node, Result, Snapshot, Tree, component,
};

const CHUNK: usize = 4096;

const MAX_FAILURE_CHARS: usize = 256;

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Packet {
    Failure {
        message: String,
    },

    Header {
        version: u32,

        #[serde(with = "encoding")]
        name: Vec<u8>,

        contents: bool,

        count: usize,

        identity: ContentDigest,
    },

    Entry {
        entry: Entry,
    },

    Data {
        index: usize,

        #[serde(with = "encoding")]
        bytes: Vec<u8>,
    },

    EndFile {
        index: usize,
    },

    Complete {
        identity: ContentDigest,
    },
}

pub fn send_failure(output: &mut impl Write, message: &str) -> io::Result<()> {
    write_frame(
        output,
        &Packet::Failure {
            message: truncate(message, MAX_FAILURE_CHARS),
        },
    )
}

impl Snapshot {
    pub fn send(&self, output: &mut impl Write) -> Result<()> {
        let identity = self.tree.identity()?;
        write_frame(
            output,
            &Packet::Header {
                version: VERSION,
                name: self.tree.name.clone(),
                contents: self.tree.contents,
                count: self.tree.entries.len(),
                identity: identity.clone(),
            },
        )?;
        for entry in &self.tree.entries {
            write_frame(
                output,
                &Packet::Entry {
                    entry: entry.clone(),
                },
            )?;
        }

        for (index, entry) in self.tree.entries.iter().enumerate() {
            if let Node::File { bytes, digest, .. } = &entry.node {
                self.send_payload(output, index, *bytes, digest)?;
            }
        }

        write_frame(output, &Packet::Complete { identity })?;
        output.flush()?;
        Ok(())
    }

    fn send_payload(
        &self,
        output: &mut impl Write,
        index: usize,
        length: u64,
        digest: &ContentDigest,
    ) -> Result<()> {
        let mut file = HashingReader::new(self.payload(index)?.take(length.saturating_add(1)));
        let mut bytes = [0; CHUNK];
        loop {
            let count = file.read(&mut bytes)?;
            if count == 0 {
                break;
            }

            if file.length() > length {
                return Err(Error::invalid("copy payload changed before sending"));
            }

            write_frame(
                output,
                &Packet::Data {
                    index,
                    bytes: bytes[..count].to_vec(),
                },
            )?;
        }

        if file.length() != length || file.digest() != *digest {
            return Err(Error::invalid("copy payload changed before sending"));
        }

        write_frame(output, &Packet::EndFile { index })?;
        Ok(())
    }

    pub fn receive(input: &mut impl Read, scratch: &Path) -> Result<Self> {
        let (tree, identity, metadata) = receive_tree(input)?;
        let mut snapshot = Self::create(tree, scratch)?;
        snapshot.metadata = metadata;
        for (index, entry) in snapshot.tree.entries.iter().enumerate() {
            if let Node::File { bytes, digest, .. } = &entry.node {
                snapshot.receive_payload(input, index, *bytes, digest)?;
            }
        }
        match packet(input)? {
            Packet::Complete { identity: actual } if actual == identity => Ok(snapshot),
            _ => Err(Error::invalid("copy completion identity mismatch")),
        }
    }

    fn receive_payload(
        &self,
        input: &mut impl Read,
        index: usize,
        length: u64,
        digest: &ContentDigest,
    ) -> Result<()> {
        let mut output = HashingWriter::new(self.create_payload(index)?);
        loop {
            match packet(input)? {
                Packet::Data {
                    index: actual,
                    bytes,
                } if actual == index && !bytes.is_empty() && bytes.len() <= CHUNK => {
                    if output.length().saturating_add(len_u64(bytes.len())) > length {
                        return Err(Error::invalid("copy payload exceeds declared length"));
                    }

                    output.write_all(&bytes)?;
                }
                Packet::EndFile { index: actual } if actual == index => break,
                _ => return Err(Error::invalid("invalid copy payload sequence")),
            }
        }

        if output.length() != length || output.digest() != *digest {
            return Err(Error::invalid("copy payload checksum mismatch"));
        }
        Ok(())
    }
}

fn receive_tree(input: &mut impl Read) -> Result<(Tree, ContentDigest, usize)> {
    let Packet::Header {
        version,
        name,
        contents,
        count,
        identity,
    } = packet(input)?
    else {
        return Err(Error::invalid("missing copy header"));
    };
    if version != VERSION || count == 0 || count > MAX_ENTRIES {
        return Err(Error::invalid(
            "unsupported copy version or invalid header limits",
        ));
    }

    component(&name)?;
    let mut entries = Vec::with_capacity(count);
    let mut metadata = 0_usize;
    for _ in 0..count {
        let Packet::Entry { entry } = packet(input)? else {
            return Err(Error::invalid("missing copy metadata entry"));
        };
        if entry.path.len() > MAX_PATH
            || matches!(&entry.node, Node::Symlink { target } if target.len() > MAX_PATH)
        {
            return Err(Error::invalid("copy path or link exceeds its limit"));
        }

        metadata += entry.metadata_bytes();
        if metadata > MAX_METADATA {
            return Err(Error::invalid("copy metadata exceeds its limit"));
        }

        entries.push(entry);
    }

    let tree = Tree {
        name,
        contents,
        entries,
    };
    tree.validate()?;
    if tree.identity()? != identity {
        return Err(Error::invalid("copy manifest checksum mismatch"));
    }
    Ok((tree, identity, metadata))
}

fn packet(input: &mut impl Read) -> Result<Packet> {
    match read_frame(input)? {
        Packet::Failure { message } => Err(Error::internal(format!(
            "copy source failed: {}",
            truncate(&message, MAX_FAILURE_CHARS)
        ))),
        packet => Ok(packet),
    }
}
