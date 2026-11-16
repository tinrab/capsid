use std::io::{self, Read};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{ExitOutcome, MAX_FRAME_BYTES};

pub const VERSION: u32 = crate::VERSION;

pub const PORT: u32 = 1027;

pub const CHUNK: usize = 4096;

pub const BUFFER_BYTES: usize = 64 * 1024;

pub const MAX_ACTIVE: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Options {
    pub tty: bool,

    pub stdin: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Size {
    pub rows: u16,

    pub columns: u16,
}

impl Size {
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

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attach {
    pub version: u32,

    pub attempt_id: String,

    pub exec_id: String,

    pub offset: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Input {
    Data { bytes: Vec<u8> },

    Resize { size: Size },

    Eof,

    Signal { signal: i32 },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    Unknown,

    Busy,

    OffsetAhead,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    Rejected {
        reason: Rejection,
    },

    Attached,

    Gap {
        offset: u64,
    },

    Data {
        offset: u64,

        stderr: bool,

        bytes: Vec<u8>,
    },

    Exit {
        outcome: ExitOutcome,
    },

    Error {
        message: String,
    },
}

#[derive(Default)]
pub struct Decoder {
    header: [u8; 4],
    header_read: usize,
    body: Vec<u8>,
    body_read: usize,
}

impl Decoder {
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
    use std::{io::Write, os::unix::net::UnixStream};

    use super::*;

    #[test]
    fn test_fragmented_frames_survive_nonblocking_reads_and_reject_oversized_headers()
    -> io::Result<()> {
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
