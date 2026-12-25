use std::io::{self, Read, Write};

use capsid_core::{
    Category, Failure, frame, len_u64,
    units::{KIB, bytes_usize},
};
use serde::{Serialize, de::DeserializeOwned};

pub const MAX_FRAME_BYTES: usize = bytes_usize(64 * KIB);

pub fn decode_frame<T: DeserializeOwned>(body: &[u8]) -> io::Result<T> {
    serde_json::from_slice(body).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

pub fn encode_frame<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    let body = serde_json::to_vec(value)?;
    let mut encoded = Vec::with_capacity(frame::HEADER_BYTES + body.len());
    frame::write_prefixed(&mut encoded, &body, MAX_FRAME_BYTES)?;
    Ok(encoded)
}

pub fn read_frame<T: DeserializeOwned>(reader: &mut impl Read) -> io::Result<T> {
    decode_frame(&read_frame_body(reader)?)
}

pub fn read_frame_body(reader: &mut impl Read) -> io::Result<Vec<u8>> {
    frame::read_prefixed(reader, MAX_FRAME_BYTES)
}

pub fn write_frame<T: Serialize>(writer: &mut impl Write, value: &T) -> io::Result<()> {
    writer.write_all(&encode_frame(value)?)?;
    writer.flush()
}

pub fn read_bounded(reader: impl Read, max: u64) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(max.saturating_add(1)).read_to_end(&mut bytes)?;
    if len_u64(bytes.len()) > max {
        return Err(io::Error::new(
            io::ErrorKind::FileTooLarge,
            Failure::new(Category::InvalidInput, format!("input exceeds {max} bytes")),
        ));
    }
    Ok(bytes)
}

#[derive(Default)]
pub struct FrameDecoder {
    header: [u8; frame::HEADER_BYTES],

    header_read: usize,

    body: Vec<u8>,

    body_read: usize,
}

impl FrameDecoder {
    pub fn read<T: DeserializeOwned>(&mut self, reader: &mut impl Read) -> io::Result<Option<T>> {
        loop {
            let buffer = if self.header_read < frame::HEADER_BYTES {
                &mut self.header[self.header_read..]
            } else {
                &mut self.body[self.body_read..]
            };
            match reader.read(buffer) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(count) if self.header_read < frame::HEADER_BYTES => {
                    self.header_read += count;
                    if self.header_read == frame::HEADER_BYTES {
                        self.body
                            .resize(frame::length(self.header, MAX_FRAME_BYTES)?, 0);
                    }
                }
                Ok(count) => {
                    self.body_read += count;
                    if self.body_read == self.body.len() {
                        let value = decode_frame(&self.body)?;
                        *self = Self::default();
                        return Ok(Some(value));
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }
}
