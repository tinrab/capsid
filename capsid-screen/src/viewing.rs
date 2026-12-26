use std::mem;

use capsid_core::units::bytes_usize;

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

const FENCE: u8 = 248;

// What a client of a VNC server sends, without anything that would use the
// screen: only what gets it pictures passes.
#[derive(Default)]
pub(crate) struct Viewing {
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

impl Viewing {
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
                self.stage = Stage::Messages;
                Some(vec![SHARED])
            }
            Stage::Messages => Some(message),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HELLO: &[u8] = b"RFB 003.008\n\x01\x00";

    const LOOK: [u8; 10] = [REQUEST_UPDATE, 1, 0, 0, 0, 0, 4, 0, 3, 0];

    #[test]
    fn test_a_viewer_gets_pictures_and_cannot_use_the_screen() {
        let offer = [CUT_TEXT, 0, 0, 0, 0, 0, 0, 2, b'h', b'i'];
        let sent = [HELLO, &offer, &LOOK].concat();
        let seen = [b"RFB 003.008\n\x01\x01".as_slice(), &LOOK].concat();
        assert_eq!(Viewing::default().pass(&sent), Some(seen.clone()));

        // However the browser cuts it.
        let mut viewing = Viewing::default();
        let pieces: Option<Vec<_>> = sent.iter().map(|byte| viewing.pass(&[*byte])).collect();
        assert_eq!(pieces.map(|pieces| pieces.concat()), Some(seen));

        for steers in [
            // A key, the pointer, the screen's size, and a key of QEMU's.
            &[4, 1, 0, 0, 0, 0, 0, 97][..],
            &[5, 1, 0, 9, 0, 9],
            &[251, 0, 4, 0, 3, 0, 0, 0],
            &[255, 0, 0, 1, 0, 0, 0, 97, 0, 0, 0, 30],
        ] {
            let sent = [HELLO, &LOOK, steers].concat();
            assert_eq!(Viewing::default().pass(&sent), None);
        }
        assert_eq!(Viewing::default().pass(b"RFB 003.003\n"), None);
    }
}
