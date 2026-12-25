use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read},
};

use flate2::read::MultiGzDecoder;
use ruzstd::decoding::{
    BlockDecodingStrategy, FrameDecoder,
    errors::{FrameDecoderError, ReadFrameHeaderError},
};

use crate::selection::LayerEncoding;

impl LayerEncoding {
    // The tar stream of a layer blob.
    pub(crate) fn decode(self, file: File) -> Box<dyn Read> {
        match self {
            Self::Tar => Box::new(file),
            Self::Gzip => Box::new(MultiGzDecoder::new(file)),
            Self::Zstd => Box::new(ZstdReader::new(file)),
        }
    }
}

// Reads every frame of a zstd stream. Tools that let a client fetch parts of a
// layer write many frames, with an index in skippable ones.
struct ZstdReader<R> {
    source: BufReader<R>,

    decoder: FrameDecoder,

    in_frame: bool,
}

impl<R: Read> ZstdReader<R> {
    fn new(source: R) -> Self {
        Self {
            source: BufReader::new(source),
            decoder: FrameDecoder::new(),
            in_frame: false,
        }
    }

    // Starts the next frame with content, and returns false at the end.
    fn next_frame(&mut self) -> io::Result<bool> {
        while !self.source.fill_buf()?.is_empty() {
            match self.decoder.reset(&mut self.source) {
                Ok(()) => return Ok(true),
                Err(FrameDecoderError::ReadFrameHeaderError(ReadFrameHeaderError::SkipFrame {
                    length,
                    ..
                })) => {
                    let length = u64::from(length);
                    let skipped = io::copy(&mut (&mut self.source).take(length), &mut io::sink())?;
                    if skipped != length {
                        return Err(io::ErrorKind::UnexpectedEof.into());
                    }
                }
                Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidData, error)),
            }
        }
        Ok(false)
    }
}

impl<R: Read> Read for ZstdReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }

        loop {
            if !self.in_frame {
                if !self.next_frame()? {
                    return Ok(0);
                }

                self.in_frame = true;
            }

            while self.decoder.can_collect() < buffer.len() && !self.decoder.is_finished() {
                let missing = buffer.len() - self.decoder.can_collect();
                self.decoder
                    .decode_blocks(&mut self.source, BlockDecodingStrategy::UptoBytes(missing))
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            }

            let count = self.decoder.read(buffer)?;
            if count > 0 {
                return Ok(count);
            }

            self.in_frame = false;
        }
    }
}
