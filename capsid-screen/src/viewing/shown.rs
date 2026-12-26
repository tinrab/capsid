use capsid_core::units::bytes_usize;

use super::{
    COPY_RECTANGLE, CURSOR, DESKTOP_NAME, DESKTOP_SIZE, EXTENDED_DESKTOP_SIZE, FENCE,
    LAST_RECTANGLE, RAW, ZRLE,
};

const VERSION_BYTES: usize = 12;

// The last version in which a server that asks for no password doesn't say
// that the client is welcome.
const SILENT_VERSION: &[u8] = b"RFB 003.007\n";

const RECTANGLE_BYTES: usize = 12;

// `Asked` refuses other formats.
const BYTES_PER_PIXEL: usize = 4;

const UPDATE: u8 = 0;

const COLOR_MAP: u8 = 1;

const BELL: u8 = 2;

const CUT_TEXT: u8 = 3;

const END_OF_CONTINUOUS_UPDATES: u8 = 150;

// What a VNC server sends to a client that only watches, without the
// clipboard. It passes as it comes, so only the start of a message is held.
#[derive(Default)]
pub(crate) struct Shown {
    stage: Stage,

    held: Vec<u8>,

    // What is left of the message whose length is known.
    left: usize,

    // Whether that message is a clipboard.
    dropped: bool,

    // What is left of an update.
    rectangles: u16,
}

#[derive(Clone, Copy, Default)]
enum Stage {
    #[default]
    Version,

    Security {
        silent: bool,
    },

    Welcome,

    // Why the server doesn't want the client.
    Refusal,

    Screen,

    Messages,
}

enum Message {
    // Its length.
    Passes(usize),

    Dropped(usize),

    Refused,

    // Its length isn't known yet.
    Begun,
}

impl Shown {
    // What the client may see of `bytes`; `None` ends the connection.
    pub(crate) fn pass(&mut self, bytes: &[u8]) -> Option<Vec<u8>> {
        self.held.extend_from_slice(bytes);
        let mut passed = Vec::with_capacity(self.held.len());
        let mut at = 0;
        loop {
            let here = self.left.min(self.held.len() - at);
            if !self.dropped {
                passed.extend_from_slice(&self.held[at..at + here]);
            }

            at += here;
            self.left -= here;
            if self.left > 0 {
                break;
            }

            let next = match self.stage {
                Stage::Messages if self.rectangles > 0 => rectangle(&self.held[at..]),
                Stage::Messages => message(&self.held[at..]),
                stage => greeting(stage, &self.held[at..]),
            };
            (self.left, self.dropped) = match next {
                Message::Passes(length) => (length, false),
                Message::Dropped(length) => (length, true),
                Message::Begun => break,
                Message::Refused => return None,
            };
            self.advance(at);
        }

        self.held.drain(..at);
        Some(passed)
    }

    // Takes note of the message that starts at `at`.
    fn advance(&mut self, at: usize) {
        let message = &self.held[at..];
        self.stage = match self.stage {
            Stage::Version => Stage::Security {
                silent: message.starts_with(SILENT_VERSION),
            },
            Stage::Security { .. } if message[0] == 0 => Stage::Refusal,
            Stage::Security { silent: true } => Stage::Screen,
            Stage::Security { silent: false } => Stage::Welcome,
            Stage::Welcome if message.starts_with(&[0; 4]) => Stage::Screen,
            Stage::Welcome | Stage::Refusal => Stage::Refusal,
            Stage::Screen => Stage::Messages,
            Stage::Messages => {
                self.rectangles = match (self.rectangles, message) {
                    (0, [UPDATE, _, high, low, ..]) => u16::from_be_bytes([*high, *low]),
                    (0, _) => 0,
                    (_, rectangle) if encoding(rectangle) == Some(LAST_RECTANGLE) => 0,
                    (left, _) => left - 1,
                };
                Stage::Messages
            }
        };
    }
}

fn greeting(stage: Stage, held: &[u8]) -> Message {
    let length = match (stage, held) {
        (Stage::Version, [_, ..]) if held.len() >= VERSION_BYTES => Some(VERSION_BYTES),
        // The kinds of security that the server offers.
        (Stage::Security { .. }, [count, ..]) => Some(1 + usize::from(*count)),
        (Stage::Welcome, [_, _, _, _, ..]) => Some(4),
        (Stage::Refusal, _) => with_text(0, held),
        // The size, the format of the pixels, and a name.
        (Stage::Screen, _) => with_text(20, held),
        _ => None,
    };
    length.map_or(Message::Begun, Message::Passes)
}

fn message(held: &[u8]) -> Message {
    let length = match held {
        [UPDATE, _, _, _, ..] => Some(4),
        [COLOR_MAP, _, _, _, high, low, ..] => {
            Some(6 + 6 * usize::from(u16::from_be_bytes([*high, *low])))
        }
        [BELL | END_OF_CONTINUOUS_UPDATES, ..] => Some(1),
        // An extended one has a negative length.
        [CUT_TEXT, _, _, _, a, b, c, d, ..] => {
            let length = i32::from_be_bytes([*a, *b, *c, *d]).unsigned_abs();
            return Message::Dropped(8 + bytes_usize(u64::from(length)));
        }
        [FENCE, _, _, _, _, _, _, _, length, ..] => Some(9 + usize::from(*length)),
        [] | [UPDATE | COLOR_MAP | CUT_TEXT | FENCE, ..] => None,
        _ => return Message::Refused,
    };
    length.map_or(Message::Begun, Message::Passes)
}

fn rectangle(held: &[u8]) -> Message {
    let Some(encoding) = encoding(held) else {
        return Message::Begun;
    };
    let edge = |at: usize| usize::from(u16::from_be_bytes([held[at], held[at + 1]]));
    let (width, height) = (edge(4), edge(6));
    let length = match encoding {
        RAW => Some(RECTANGLE_BYTES + width * height * BYTES_PER_PIXEL),
        COPY_RECTANGLE => Some(RECTANGLE_BYTES + 4),
        ZRLE | DESKTOP_NAME => with_text(RECTANGLE_BYTES, held),
        // Its pixels, and a bit for each that says whether it shows.
        CURSOR => Some(RECTANGLE_BYTES + (width * BYTES_PER_PIXEL + width.div_ceil(8)) * height),
        DESKTOP_SIZE | LAST_RECTANGLE => Some(RECTANGLE_BYTES),
        EXTENDED_DESKTOP_SIZE => held
            .get(RECTANGLE_BYTES)
            .map(|screens| RECTANGLE_BYTES + 4 + 16 * usize::from(*screens)),
        _ => return Message::Refused,
    };
    length.map_or(Message::Begun, Message::Passes)
}

fn encoding(rectangle: &[u8]) -> Option<i32> {
    let bytes = rectangle.get(8..RECTANGLE_BYTES)?;
    Some(i32::from_be_bytes(bytes.try_into().ok()?))
}

// The length of what has the length of its end at `at`.
fn with_text(at: usize, held: &[u8]) -> Option<usize> {
    let bytes = held.get(at..at + 4)?;
    let length = u32::from_be_bytes(bytes.try_into().ok()?);
    Some(at + 4 + bytes_usize(u64::from(length)))
}
