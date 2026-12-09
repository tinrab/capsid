use std::io::{self, Read, Write};

use serde::{Serialize, de::DeserializeOwned};

use crate::Error;

pub const MAX_FRAME_BYTES: usize = 64 * 1024;

pub const FRAME_HEADER_BYTES: usize = 4;

// The body length a frame header announces: never zero and at most `max`.
pub fn frame_length(header: [u8; FRAME_HEADER_BYTES], max: usize) -> io::Result<usize> {
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 || length > max {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            Error::FrameLength,
        ));
    }
    Ok(length)
}

pub fn decode_frame<T: DeserializeOwned>(body: &[u8]) -> io::Result<T> {
    serde_json::from_slice(body).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

pub fn encode_frame<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    let body = serde_json::to_vec(value)?;
    if body.is_empty() || body.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::FrameSize,
        ));
    }

    let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

pub fn read_frame<T: DeserializeOwned>(reader: &mut impl Read) -> io::Result<T> {
    decode_frame(&read_frame_body(reader)?)
}

pub fn read_frame_body(reader: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut header = [0; FRAME_HEADER_BYTES];
    reader.read_exact(&mut header)?;
    let mut body = vec![0; frame_length(header, MAX_FRAME_BYTES)?];
    reader.read_exact(&mut body)?;
    Ok(body)
}

pub fn write_frame<T: Serialize>(writer: &mut impl Write, value: &T) -> io::Result<()> {
    writer.write_all(&encode_frame(value)?)?;
    writer.flush()
}

pub fn read_bounded(reader: impl Read, max: u64) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(max.saturating_add(1)).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max {
        return Err(io::Error::new(
            io::ErrorKind::FileTooLarge,
            Error::InputSize { max },
        ));
    }
    Ok(bytes)
}

#[derive(Default)]
pub struct FrameDecoder {
    header: [u8; FRAME_HEADER_BYTES],
    header_read: usize,
    body: Vec<u8>,
    body_read: usize,
}

impl FrameDecoder {
    pub fn read<T: DeserializeOwned>(&mut self, reader: &mut impl Read) -> io::Result<Option<T>> {
        loop {
            let buffer = if self.header_read < FRAME_HEADER_BYTES {
                &mut self.header[self.header_read..]
            } else {
                &mut self.body[self.body_read..]
            };
            match reader.read(buffer) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(count) if self.header_read < FRAME_HEADER_BYTES => {
                    self.header_read += count;
                    if self.header_read == FRAME_HEADER_BYTES {
                        self.body
                            .resize(frame_length(self.header, MAX_FRAME_BYTES)?, 0);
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
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

    use capsid_core::testing::Result;

    use super::*;
    use crate::{GuestRequest, session::Input};

    #[test]
    fn test_rejects_an_oversized_length_before_reading_the_body() {
        let header = (MAX_FRAME_BYTES as u32 + 1).to_be_bytes();
        let result = read_frame::<GuestRequest>(&mut header.as_slice());
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(io::ErrorKind::InvalidData)
        );
    }

    #[test]
    fn test_rejects_an_empty_frame() {
        let result = read_frame::<GuestRequest>(&mut [0, 0, 0, 0].as_slice());
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(io::ErrorKind::InvalidData)
        );
    }

    #[test]
    fn test_truncated_frames_are_not_treated_as_requests() {
        let result = read_frame::<GuestRequest>(&mut [0, 0, 0, 8, b'{'].as_slice());
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(io::ErrorKind::UnexpectedEof)
        );
    }

    #[test]
    fn test_bounded_reads_accept_the_limit_and_reject_one_more_byte() -> Result {
        assert_eq!(read_bounded(b"four".as_slice(), 4)?, b"four");
        assert_eq!(
            read_bounded(b"fives".as_slice(), 4).err().map(|e| e.kind()),
            Some(io::ErrorKind::FileTooLarge)
        );
        Ok(())
    }

    #[test]
    fn test_fragmented_frames_survive_nonblocking_reads_and_reject_oversized_headers() -> Result {
        let (mut sender, mut receiver) = UnixStream::pair()?;
        receiver.set_nonblocking(true)?;
        let bytes = encode_frame(&Input::Data {
            bytes: b"fragmented".to_vec(),
        })?;
        let mut decoder = FrameDecoder::default();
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
