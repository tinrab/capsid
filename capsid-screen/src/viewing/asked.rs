use std::mem;

use capsid_core::units::bytes_usize;

use super::{FENCE, is_followed};

const VERSION_BYTES: usize = 12;

// With both, the client picks a security type in one byte, and then says in
// another whether it shares the screen.
const VERSIONS: [&[u8]; 2] = [b"RFB 003.007\n", b"RFB 003.008\n"];

const NO_AUTHENTICATION: u8 = 1;

const SHARED: u8 = 1;

const SET_PIXEL_FORMAT: u8 = 0;

const SET_ENCODINGS: u8 = 2;

const REQUEST_UPDATE: u8 = 3;

const CUT_TEXT: u8 = 6;

const CONTINUOUS_UPDATES: u8 = 150;

const PIXEL_BITS: u8 = 32;

// What a client of a VNC server sends, without anything that would use the
// screen: only what gets it pictures passes.
#[derive(Default)]
pub(crate) struct Asked {
    stage: Stage,

    // A message that hasn't arrived whole.
    held: Vec<u8>,

    // What is left of a clipboard that the client offers.
    skipped: usize,
}

#[derive(Default)]
enum Stage {
    #[default]
    Version,

    Security,

    Sharing,

    // Until the client set the format of the pixels, the server uses its own,
    // so `Shown` couldn't tell how long a picture is.
    Format,

    Messages,
}

enum Message {
    // Its length.
    Passes(usize),

    Skipped(usize),

    Refused,

    // Its length isn't known yet.
    Begun,
}

impl Asked {
    // What the server may see of `bytes`; `None` ends the connection.
    pub(crate) fn pass(&mut self, bytes: &[u8]) -> Option<Vec<u8>> {
        self.held.extend_from_slice(bytes);
        let mut passed = Vec::new();
        loop {
            if self.skipped > 0 {
                let here = self.held.len().min(self.skipped);
                self.held.drain(..here);
                self.skipped -= here;
                if self.skipped > 0 {
                    return Some(passed);
                }
            }

            let length = match self.next() {
                Message::Passes(length) if length <= self.held.len() => length,
                Message::Passes(_) | Message::Begun => return Some(passed),
                Message::Skipped(length) => {
                    self.skipped = length;
                    continue;
                }
                Message::Refused => return None,
            };
            let rest = self.held.split_off(length);
            let message = mem::replace(&mut self.held, rest);
            passed.extend(self.advance(message)?);
        }
    }

    fn next(&self) -> Message {
        match self.stage {
            Stage::Version => return Message::Passes(VERSION_BYTES),
            Stage::Security | Stage::Sharing => return Message::Passes(1),
            Stage::Format => {
                return match self.held[..] {
                    [] | [SET_PIXEL_FORMAT, ..] => Message::Passes(20),
                    _ => Message::Refused,
                };
            }
            Stage::Messages => {}
        }
        match self.held[..] {
            [SET_PIXEL_FORMAT, ..] => Message::Passes(20),
            [SET_ENCODINGS, _, high, low, ..] => {
                Message::Passes(4 + 4 * usize::from(u16::from_be_bytes([high, low])))
            }
            [REQUEST_UPDATE | CONTINUOUS_UPDATES, ..] => Message::Passes(10),
            [FENCE, _, _, _, _, _, _, _, length, ..] => Message::Passes(9 + usize::from(length)),
            // A viewer that only watches offers its clipboard too, which must
            // not end its connection. An extended one has a negative length.
            [CUT_TEXT, _, _, _, a, b, c, d, ..] => {
                let length = i32::from_be_bytes([a, b, c, d]).unsigned_abs();
                Message::Skipped(8 + bytes_usize(u64::from(length)))
            }
            [] | [SET_ENCODINGS | FENCE | CUT_TEXT, ..] => Message::Begun,
            _ => Message::Refused,
        }
    }

    fn advance(&mut self, message: Vec<u8>) -> Option<Vec<u8>> {
        match self.stage {
            Stage::Version => {
                self.stage = Stage::Security;
                VERSIONS.contains(&message.as_slice()).then_some(message)
            }
            Stage::Security => {
                self.stage = Stage::Sharing;
                (message == [NO_AUTHENTICATION]).then_some(message)
            }
            // One that doesn't share would end the connections of the others.
            Stage::Sharing => {
                self.stage = Stage::Format;
                Some(vec![SHARED])
            }
            Stage::Format => {
                self.stage = Stage::Messages;
                with_known_pixels(message)
            }
            Stage::Messages => match message[0] {
                SET_PIXEL_FORMAT => with_known_pixels(message),
                SET_ENCODINGS => followed(&message),
                _ => Some(message),
            },
        }
    }
}

fn with_known_pixels(message: Vec<u8>) -> Option<Vec<u8>> {
    (message[4] == PIXEL_BITS).then_some(message)
}

// The encodings of the client without those that `Shown` can't follow.
fn followed(message: &[u8]) -> Option<Vec<u8>> {
    let (encodings, _) = message[4..].as_chunks::<4>();
    let kept: Vec<_> = encodings
        .iter()
        .filter(|encoding| is_followed(i32::from_be_bytes(**encoding)))
        .collect();
    let count = u16::try_from(kept.len()).ok()?;
    let mut passed = vec![SET_ENCODINGS, 0];
    passed.extend(count.to_be_bytes());
    passed.extend(kept.into_iter().flatten());
    Some(passed)
}
