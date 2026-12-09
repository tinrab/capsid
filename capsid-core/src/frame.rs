use std::io::{self, Read, Write};

use crate::range;

// A frame is a big-endian `u32` length followed by that many bytes, never
// zero and at most a limit that the format sets.
pub const HEADER_BYTES: usize = 4;

const NAME: &str = "frame length";

pub fn header(length: usize, max: usize) -> io::Result<[u8; HEADER_BYTES]> {
    range::check(NAME, length, 1..=max)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let length = u32::try_from(length)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    Ok(length.to_be_bytes())
}

// The body length a received header announces.
pub fn length(header: [u8; HEADER_BYTES], max: usize) -> io::Result<usize> {
    let length = usize::try_from(u32::from_be_bytes(header))
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    range::check(NAME, length, 1..=max)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(length)
}

pub fn write_prefixed(writer: &mut impl Write, bytes: &[u8], max: usize) -> io::Result<()> {
    writer.write_all(&header(bytes.len(), max)?)?;
    writer.write_all(bytes)
}

pub fn read_prefixed(reader: &mut impl Read, max: usize) -> io::Result<Vec<u8>> {
    let mut header = [0; HEADER_BYTES];
    reader.read_exact(&mut header)?;
    let mut bytes = vec![0; length(header, max)?];
    reader.read_exact(&mut bytes)?;
    Ok(bytes)
}

// Reads the next frame of a sequence, or None when the input ends before the
// frame starts; an input that ends inside a frame is truncated.
pub fn read_prefixed_or_end(reader: &mut impl Read, max: usize) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0; HEADER_BYTES];
    let mut filled = 0;
    while filled < HEADER_BYTES {
        match reader.read(&mut header[filled..]) {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(count) => filled += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }

    let mut bytes = vec![0; length(header, max)?];
    reader.read_exact(&mut bytes)?;
    Ok(Some(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_a_written_frame_reads_back() -> Result {
        let mut buffer = Vec::new();
        write_prefixed(&mut buffer, b"body", 8)?;
        assert_eq!(buffer, [0, 0, 0, 4, b'b', b'o', b'd', b'y']);
        assert_eq!(read_prefixed(&mut buffer.as_slice(), 8)?, b"body");
        Ok(())
    }

    #[test]
    fn test_a_sequence_ends_only_between_frames() -> Result {
        let mut buffer = Vec::new();
        write_prefixed(&mut buffer, b"one", 8)?;
        let mut input = buffer.as_slice();
        assert_eq!(
            read_prefixed_or_end(&mut input, 8)?.as_deref(),
            Some(b"one".as_slice())
        );
        assert_eq!(read_prefixed_or_end(&mut input, 8)?, None);
        assert_eq!(
            read_prefixed_or_end(&mut [0, 0].as_slice(), 8)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::UnexpectedEof)
        );
        Ok(())
    }

    #[test]
    fn test_empty_and_oversized_frames_are_refused() {
        let kind = |result: io::Result<()>| result.err().map(|error| error.kind());
        assert_eq!(
            kind(write_prefixed(&mut Vec::new(), b"", 8)),
            Some(io::ErrorKind::InvalidInput)
        );
        assert_eq!(
            kind(write_prefixed(&mut Vec::new(), b"too long", 4)),
            Some(io::ErrorKind::InvalidInput)
        );
        assert_eq!(
            read_prefixed(&mut [0, 0, 0, 9].as_slice(), 8)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
    }
}
