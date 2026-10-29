//! Streaming exec attachments. Process creation uses the management service.

use std::io::{self, Read};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{ExitOutcome, MAX_FRAME_BYTES};

/// Streaming exec protocol, negotiated independently of management RPC.
pub const VERSION: u32 = crate::VERSION;
/// Guest attachment service. Connecting never creates a process.
pub const PORT: u32 = 1027;
/// Maximum bytes in one input or output chunk.
pub const CHUNK: usize = 4096;
/// Maximum retained output and pending input per command, separately.
pub const BUFFER_BYTES: usize = 64 * 1024;
/// Maximum concurrently attached or running streaming commands per guest.
pub const MAX_ACTIVE: usize = 16;

/// Choices fixed when a command is created.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Options {
    /// Allocate a guest controlling terminal, merging stderr into stdout.
    pub tty: bool,
    /// Accept input. Without a PTY, disabled stdin is closed at creation.
    pub stdin: bool,
}

/// A terminal size, independent of host-specific ioctl layouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Size {
    /// Terminal rows. Zero is invalid.
    pub rows: u16,
    /// Terminal columns. Zero is invalid.
    pub columns: u16,
}

impl Size {
    /// Reject unusable terminal dimensions at the protocol boundary.
    pub fn validate(self) -> io::Result<()> {
        if self.rows == 0 || self.columns == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "terminal dimensions must be positive",
            ));
        }
        Ok(())
    }
}

/// Attachment identity and output position. An unknown ID is never executed.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attach {
    /// Streaming version.
    pub version: u32,
    /// Immutable VM boot identity.
    pub attempt_id: String,
    /// Original command creation identity.
    pub exec_id: String,
    /// Next output byte requested. Old positions produce an explicit gap.
    pub offset: u64,
}

/// Input accepted from one attached client.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Input {
    /// At most CHUNK bytes, never interpreted as a shell command by the agent.
    Data {
        /// Input bytes.
        bytes: Vec<u8>,
    },
    /// Resize the guest PTY and notify its foreground process group.
    Resize {
        /// New terminal size.
        size: Size,
    },
    /// Close a pipe's input after queued bytes. PTYs use their terminal EOF key.
    Eof,
    /// Signal the terminal foreground group, or the pipe command's process group.
    Signal {
        /// Only SIGINT, SIGQUIT, SIGTERM, and SIGHUP are accepted.
        signal: i32,
    },
}

/// Reasons an attachment handshake can be rejected without executing anything.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    /// Unknown command, boot identity, or service version.
    Unknown,
    /// Another live transport currently owns this command's input.
    Busy,
    /// The requested byte position is beyond the command's output.
    OffsetAhead,
}

/// Output and retained exit status sent to an attachment.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    /// No attachment was granted. Retrying never creates a process.
    Rejected {
        /// Typed handshake failure.
        reason: Rejection,
    },
    /// Attachment owns this command's input until its transport closes.
    Attached,
    /// Requested output is no longer retained.
    Gap {
        /// First retained byte.
        offset: u64,
    },
    /// One chunk. A PTY merges both output streams.
    Data {
        /// First byte's absolute position across both streams.
        offset: u64,
        /// True for stderr in pipe mode.
        stderr: bool,
        /// Output bytes.
        bytes: Vec<u8>,
    },
    /// Leader exit observed by PID 1 and all output drained.
    Exit {
        /// Actual command result.
        outcome: ExitOutcome,
    },
    /// Attachment failed. This does not terminate the command or instance.
    Error {
        /// Bounded diagnostic.
        message: String,
    },
}

/// Incremental length-prefixed JSON decoding for nonblocking sockets. Partial
/// headers and bodies survive WouldBlock; allocation is bounded before parsing.
#[derive(Default)]
pub struct Decoder {
    header: [u8; 4],
    header_read: usize,
    body: Vec<u8>,
    body_read: usize,
}

impl Decoder {
    /// Read at most one frame, returning None only for temporary unavailability.
    pub fn read<T: DeserializeOwned>(&mut self, reader: &mut impl Read) -> io::Result<Option<T>> {
        loop {
            let buffer = if self.header_read < 4 {
                &mut self.header[self.header_read..]
            } else {
                &mut self.body[self.body_read..]
            };
            match reader.read(buffer) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "attachment disconnected",
                    ));
                }
                Ok(count) if self.header_read < 4 => {
                    self.header_read += count;
                    if self.header_read == 4 {
                        let length = u32::from_be_bytes(self.header) as usize;
                        if length == 0 || length > MAX_FRAME_BYTES {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "invalid session frame length",
                            ));
                        }
                        self.body.resize(length, 0);
                    }
                }
                Ok(count) => {
                    self.body_read += count;
                    if self.body_read == self.body.len() {
                        let value = serde_json::from_slice(&self.body).map_err(io::Error::other)?;
                        *self = Self::default();
                        return Ok(Some(value));
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{io::Write, os::unix::net::UnixStream};

    #[test]
    fn fragmented_frames_survive_nonblocking_reads_and_reject_oversized_headers() -> io::Result<()>
    {
        let (mut sender, mut receiver) = UnixStream::pair()?;
        receiver.set_nonblocking(true)?;
        let mut bytes = Vec::new();
        crate::write_frame(
            &mut bytes,
            &Input::Data {
                bytes: b"fragmented".to_vec(),
            },
        )?;
        let mut decoder = Decoder::default();
        for (index, byte) in bytes.iter().enumerate() {
            sender.write_all(&[*byte])?;
            let result = decoder.read::<Input>(&mut receiver)?;
            if index + 1 == bytes.len() {
                assert!(matches!(result, Some(Input::Data { bytes }) if bytes == b"fragmented"));
            } else {
                assert!(result.is_none());
            }
        }
        sender.write_all(&((MAX_FRAME_BYTES + 1) as u32).to_be_bytes())?;
        assert_eq!(
            decoder
                .read::<Input>(&mut receiver)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
        Ok(())
    }
}
