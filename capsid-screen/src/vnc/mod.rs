mod keys;

use std::{io, ops::Range, time::Duration};

use capsid_core::units::MIB;
use capsid_host::{Error, Result};
use png::{BitDepth, ColorType, Encoder};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, copy, sink};

use self::keys::Chord;

// How long the VNC server may take for the handshake, or for one picture.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

// The protocol of RFC 6143.
const VERSION: &[u8; 12] = b"RFB 003.008\n";

const NO_AUTHENTICATION: u8 = 1;

const MAX_WIDTH: u16 = 3840;

const MAX_HEIGHT: u16 = 2160;

// Of a name, a reason, or a clipboard, which nothing here keeps.
const MAX_TEXT_BYTES: u64 = MIB;

const BYTES_PER_PIXEL: usize = 4;

const RAW_ENCODING: i32 = 0;

// 32 bits a pixel, of which 24 count, little-endian and in true color, with
// red in the first byte.
const PIXEL_FORMAT: [u8; 16] = [32, 24, 0, 1, 0, 255, 0, 255, 0, 255, 0, 8, 16, 0, 0, 0];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Button {
    Left,

    Middle,

    Right,

    // One step of the wheel, which the protocol sends as a click.
    WheelUp,

    WheelDown,

    WheelLeft,

    WheelRight,
}

impl Button {
    fn mask(self) -> u8 {
        1 << match self {
            Self::Left => 0,
            Self::Middle => 1,
            Self::Right => 2,
            Self::WheelUp => 3,
            Self::WheelDown => 4,
            Self::WheelLeft => 5,
            Self::WheelRight => 6,
        }
    }
}

// One picture of a screen, three bytes a pixel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub width: u16,

    pub height: u16,

    pub rgb: Vec<u8>,
}

impl Frame {
    // The picture at a size no larger than its own, each pixel the average of
    // those it stands for.
    pub fn scaled(self, width: u16, height: u16) -> Self {
        if (width, height) == (self.width, self.height) {
            return self;
        }

        let columns = spans(self.width, width);
        let mut rgb = Vec::with_capacity(usize::from(width) * usize::from(height) * 3);
        for rows in spans(self.height, height) {
            for columns in &columns {
                rgb.extend(self.average(rows.clone(), columns.clone()));
            }
        }
        Self { width, height, rgb }
    }

    fn average(&self, rows: Range<usize>, columns: Range<usize>) -> [u8; 3] {
        let count = rows.len() * columns.len();
        let mut sums = [0; 3];
        for row in rows {
            let line = row * usize::from(self.width);
            let pixels = &self.rgb[(line + columns.start) * 3..(line + columns.end) * 3];
            for pixel in pixels.as_chunks::<3>().0 {
                for (sum, value) in sums.iter_mut().zip(pixel) {
                    *sum += usize::from(*value);
                }
            }
        }
        // An average of bytes is one.
        sums.map(|sum| u8::try_from(sum / count).unwrap_or_default())
    }

    pub fn png(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let mut encoder = Encoder::new(&mut bytes, self.width.into(), self.height.into());
        encoder.set_color(ColorType::Rgb);
        encoder.set_depth(BitDepth::Eight);
        encoder
            .write_header()
            .and_then(|mut writer| writer.write_image_data(&self.rgb))
            .map_err(|error| Error::internal("a picture was not encoded").with_source(error))?;
        Ok(bytes)
    }
}

// The pixels of an edge that each pixel of its smaller copy stands for.
fn spans(edge: u16, scaled: u16) -> Vec<Range<usize>> {
    let (edge, scaled) = (usize::from(edge), usize::from(scaled));
    (0..scaled)
        .map(|at| at * edge / scaled..(at + 1) * edge / scaled)
        .collect()
}

// A client of the VNC server at the other end of `stream`, which a sandbox
// runs, so nothing it says is trusted.
pub struct Screen<S> {
    stream: S,

    width: u16,

    height: u16,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Screen<S> {
    pub async fn open(stream: S) -> Result<Self> {
        let mut screen = Self {
            stream,
            width: 0,
            height: 0,
        };
        answered(screen.greet()).await?;
        Ok(screen)
    }

    async fn greet(&mut self) -> Result<()> {
        let version: [u8; 12] = self.read().await.map_err(|error| {
            Error::not_found("the sandbox has no screen: no VNC server answers on its port 5900")
                .with_source(error)
        })?;
        if !version.starts_with(b"RFB 003.") || version < *b"RFB 003.007\n" {
            return Err(Error::unsupported(
                "the server on the sandbox's port 5900 doesn't speak VNC 3.7 or later",
            ));
        }

        let later = version >= *VERSION;
        self.send(if later { VERSION } else { &version }).await?;

        let count: [u8; 1] = self.read().await?;
        if count == [0] {
            return Err(self.refused().await);
        }

        let mut kinds = vec![0; usize::from(count[0])];
        self.stream.read_exact(&mut kinds).await?;
        if !kinds.contains(&NO_AUTHENTICATION) {
            return Err(Error::denied(
                "the sandbox's VNC server asks for a password; start it without one",
            ));
        }

        self.send(&[NO_AUTHENTICATION]).await?;
        if later && self.read_u32().await? != 0 {
            return Err(self.refused().await);
        }

        // Others may watch the screen too.
        self.send(&[1]).await?;
        self.width = self.read_u16().await?;
        self.height = self.read_u16().await?;
        if !(1..=MAX_WIDTH).contains(&self.width) || !(1..=MAX_HEIGHT).contains(&self.height) {
            return Err(Error::unsupported(format!(
                "the screen has {}x{} pixels; at most {MAX_WIDTH}x{MAX_HEIGHT} can be shown",
                self.width, self.height
            )));
        }

        let _format: [u8; 16] = self.read().await?;
        self.skip_text().await?;

        let mut wanted = vec![0; 4];
        wanted.extend(PIXEL_FORMAT);
        wanted.extend([2, 0]);
        wanted.extend(1_u16.to_be_bytes());
        wanted.extend(RAW_ENCODING.to_be_bytes());
        self.send(&wanted).await?;
        Ok(())
    }

    async fn refused(&mut self) -> Error {
        match self.skip_text().await {
            Ok(()) => Error::denied("the sandbox's VNC server refused the connection"),
            Err(error) => error,
        }
    }

    pub fn size(&self) -> (u16, u16) {
        (self.width, self.height)
    }

    // What the screen shows now, all of it.
    pub async fn picture(&mut self) -> Result<Frame> {
        answered(self.paint()).await
    }

    async fn paint(&mut self) -> Result<Frame> {
        let pixels = usize::from(self.width) * usize::from(self.height);
        let mut frame = Frame {
            width: self.width,
            height: self.height,
            rgb: vec![0; pixels * 3],
        };
        // A server may send the picture in several updates.
        let mut painted = 0;
        while painted < pixels {
            let mut request = vec![3, 0, 0, 0, 0, 0];
            request.extend(self.width.to_be_bytes());
            request.extend(self.height.to_be_bytes());
            self.send(&request).await?;
            painted += self.update(&mut frame).await?;
        }
        Ok(frame)
    }

    // Reads until the next update, and returns how many pixels it had.
    async fn update(&mut self, frame: &mut Frame) -> Result<usize> {
        loop {
            let [kind] = self.read().await?;
            match kind {
                0 => break,
                1 => {
                    let _padding: [u8; 3] = self.read().await?;
                    let colors = self.read_u16().await?;
                    self.skip(u64::from(colors) * 6).await?;
                }
                2 => {}
                3 => {
                    let _padding: [u8; 3] = self.read().await?;
                    self.skip_text().await?;
                }
                _ => return Err(malformed()),
            }
        }

        let _padding: [u8; 1] = self.read().await?;
        let count = self.read_u16().await?;
        let mut painted = 0;
        for _ in 0..count {
            painted += self.rectangle(frame).await?;
        }
        Ok(painted)
    }

    async fn rectangle(&mut self, frame: &mut Frame) -> Result<usize> {
        let (x, y) = (self.read_u16().await?, self.read_u16().await?);
        let (width, height) = (self.read_u16().await?, self.read_u16().await?);
        let encoding: [u8; 4] = self.read().await?;
        let inside = x.checked_add(width).is_some_and(|end| end <= self.width)
            && y.checked_add(height).is_some_and(|end| end <= self.height);
        if !inside || i32::from_be_bytes(encoding) != RAW_ENCODING {
            return Err(malformed());
        }

        let mut row = vec![0; usize::from(width) * BYTES_PER_PIXEL];
        for line in usize::from(y)..usize::from(y) + usize::from(height) {
            self.stream.read_exact(&mut row).await?;
            let start = (line * usize::from(self.width) + usize::from(x)) * 3;
            let (targets, _) = frame.rgb[start..].as_chunks_mut::<3>();
            let (pixels, _) = row.as_chunks::<BYTES_PER_PIXEL>();
            for (&[red, green, blue, _], target) in pixels.iter().zip(targets) {
                *target = [red, green, blue];
            }
        }
        Ok(usize::from(width) * usize::from(height))
    }

    pub async fn point(&mut self, x: u16, y: u16, held: Option<Button>) -> Result<()> {
        if x >= self.width || y >= self.height {
            return Err(Error::invalid(format!(
                "{x},{y} is outside the screen, which has {}x{} pixels",
                self.width, self.height
            )));
        }

        let mut event = vec![5, held.map_or(0, Button::mask)];
        event.extend(x.to_be_bytes());
        event.extend(y.to_be_bytes());
        Ok(self.send(&event).await?)
    }

    pub async fn click(&mut self, x: u16, y: u16, button: Button) -> Result<()> {
        self.point(x, y, None).await?;
        self.point(x, y, Some(button)).await?;
        self.point(x, y, None).await
    }

    pub async fn write(&mut self, text: &str) -> Result<()> {
        for character in text.chars() {
            let key = keys::of_character(character);
            self.key(key, true).await?;
            self.key(key, false).await?;
        }
        Ok(())
    }

    // Presses keys together, such as `ctrl+shift+t`.
    pub async fn press(&mut self, chord: &str) -> Result<()> {
        let Chord(keys) = chord.parse()?;
        for key in &keys {
            self.key(*key, true).await?;
        }

        for key in keys.iter().rev() {
            self.key(*key, false).await?;
        }
        Ok(())
    }

    async fn key(&mut self, key: u32, down: bool) -> Result<()> {
        let mut event = vec![4, u8::from(down), 0, 0];
        event.extend(key.to_be_bytes());
        Ok(self.send(&event).await?)
    }

    // A stream to another host keeps what isn't flushed.
    async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.stream.write_all(bytes).await?;
        self.stream.flush().await
    }

    async fn read<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        let mut bytes = [0; N];
        self.stream.read_exact(&mut bytes).await?;
        Ok(bytes)
    }

    async fn read_u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_be_bytes(self.read().await?))
    }

    async fn read_u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_be_bytes(self.read().await?))
    }

    async fn skip_text(&mut self) -> Result<()> {
        let length = u64::from(self.read_u32().await?);
        if length > MAX_TEXT_BYTES {
            return Err(malformed());
        }
        self.skip(length).await
    }

    async fn skip(&mut self, length: u64) -> Result<()> {
        let mut rest = (&mut self.stream).take(length);
        if copy(&mut rest, &mut sink()).await? < length {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        Ok(())
    }
}

async fn answered<T>(asked: impl Future<Output = Result<T>>) -> Result<T> {
    capsid_host::with_deadline(
        ANSWER_TIMEOUT,
        "an answer of the sandbox's VNC server",
        asked,
    )
    .await?
}

fn malformed() -> Error {
    Error::invalid("the sandbox's VNC server sent something else than it may")
}

#[cfg(test)]
mod tests;
