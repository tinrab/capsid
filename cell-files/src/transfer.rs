use std::{
    io::{self, Read, Write},
    path::Path,
};

use cell_protocol::{read_frame, write_frame};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    Entry, MAX_ENTRIES, MAX_METADATA, MAX_PATH, Snapshot, Tree, VERSION, component, invalid,
};

const CHUNK: usize = 4096;

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Packet {
    Failure {
        message: String,
    },
    Header {
        version: u32,
        name: Vec<u8>,
        contents: bool,
        count: usize,
        identity: String,
    },
    Entry {
        entry: Entry,
    },
    Data {
        index: usize,
        bytes: Vec<u8>,
    },
    EndFile {
        index: usize,
    },
    Complete {
        identity: String,
    },
}

impl Snapshot {
    /// Report a source-side failure in the snapshot stream, without publishing
    /// any received entries. Diagnostics are bounded independently of paths.
    pub fn send_failure(output: &mut impl Write, message: &str) -> io::Result<()> {
        write_frame(
            output,
            &Packet::Failure {
                message: message.chars().take(256).collect(),
            },
        )
    }
    /// Send bounded typed metadata followed by opaque, numbered file payloads.
    /// No caller path or archive member is interpreted by the transport.
    pub fn send(&self, output: &mut impl Write) -> io::Result<()> {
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
            if let crate::Node::File {
                bytes: length,
                sha256,
                ..
            } = &entry.node
            {
                let mut file = self.payload(index)?;
                let mut bytes = [0; CHUNK];
                let mut sent = 0;
                let mut digest = Sha256::new();
                loop {
                    let count = file.read(&mut bytes)?;
                    if count == 0 {
                        break;
                    }
                    sent += count as u64;
                    if sent > *length {
                        return Err(invalid("copy payload changed before sending"));
                    }
                    digest.update(&bytes[..count]);
                    write_frame(
                        output,
                        &Packet::Data {
                            index,
                            bytes: bytes[..count].to_vec(),
                        },
                    )?;
                }
                if sent != *length || format!("{:x}", digest.finalize()) != *sha256 {
                    return Err(invalid("copy payload changed before sending"));
                }
                write_frame(output, &Packet::EndFile { index })?;
            }
        }
        write_frame(output, &Packet::Complete { identity })?;
        output.flush()
    }

    /// Receive and verify a complete snapshot in caller-owned scratch storage.
    /// Failed, truncated, or malicious streams never change the destination.
    pub fn receive(input: &mut impl Read, scratch: &Path) -> io::Result<Self> {
        let Packet::Header {
            version,
            name,
            contents,
            count,
            identity,
        } = packet(input)?
        else {
            return Err(invalid("missing copy header"));
        };
        if version != VERSION || count == 0 || count > MAX_ENTRIES || identity.len() != 64 {
            return Err(invalid("unsupported copy version or invalid header limits"));
        }
        component(&name)?;
        let mut entries = Vec::with_capacity(count);
        let mut metadata = 0_usize;
        for _ in 0..count {
            let Packet::Entry { entry } = packet(input)? else {
                return Err(invalid("missing copy metadata entry"));
            };
            if entry.path.len() > MAX_PATH {
                return Err(invalid("copy path exceeds its limit"));
            }
            metadata += entry.path.len();
            match &entry.node {
                crate::Node::Symlink { target } => {
                    if target.len() > MAX_PATH {
                        return Err(invalid("copy link exceeds its limit"));
                    }
                    metadata += target.len();
                }
                crate::Node::File { sha256, .. } if sha256.len() != 64 => {
                    return Err(invalid("invalid copy digest length"));
                }
                _ => {}
            }
            if metadata > MAX_METADATA {
                return Err(invalid("copy metadata exceeds its limit"));
            }
            entries.push(entry);
        }
        let tree = Tree {
            name,
            contents,
            entries,
        };
        let bytes = tree.validate()?;
        if tree.identity()? != identity {
            return Err(invalid("copy manifest checksum mismatch"));
        }
        let storage = tempfile::Builder::new()
            .prefix("cell-copy-")
            .tempdir_in(scratch)?;
        let snapshot = Self {
            tree,
            storage,
            bytes,
            metadata,
        };
        for (index, entry) in snapshot.tree.entries.iter().enumerate() {
            if let crate::Node::File {
                bytes: length,
                sha256,
                ..
            } = &entry.node
            {
                let mut output = snapshot.create_payload(index)?;
                let mut received = 0_u64;
                let mut digest = Sha256::new();
                loop {
                    match packet(input)? {
                        Packet::Data {
                            index: actual,
                            bytes,
                        } if actual == index && !bytes.is_empty() && bytes.len() <= CHUNK => {
                            received = received
                                .checked_add(bytes.len() as u64)
                                .ok_or_else(|| invalid("copy size overflow"))?;
                            if received > *length {
                                return Err(invalid("copy payload exceeds declared length"));
                            }
                            digest.update(&bytes);
                            output.write_all(&bytes)?;
                        }
                        Packet::EndFile { index: actual } if actual == index => break,
                        _ => return Err(invalid("invalid copy payload sequence")),
                    }
                }
                if received != *length || format!("{:x}", digest.finalize()) != *sha256 {
                    return Err(invalid("copy payload checksum mismatch"));
                }
            }
        }
        match packet(input)? {
            Packet::Complete { identity: actual } if actual == identity => Ok(snapshot),
            _ => Err(invalid("copy completion identity mismatch")),
        }
    }
}

fn packet(input: &mut impl Read) -> io::Result<Packet> {
    match read_frame(input)? {
        Packet::Failure { message } => Err(io::Error::other(format!(
            "copy source failed: {}",
            message.chars().take(256).collect::<String>()
        ))),
        packet => Ok(packet),
    }
}
