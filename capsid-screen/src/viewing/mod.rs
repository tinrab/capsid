// A connection that only shows the screen, read in both directions: nothing
// that would use the screen reaches the server, and nothing that someone copied
// reaches the client. `Asked` leaves only what `Shown` can follow, so neither
// has to know what the other saw.
mod asked;
mod shown;

use capsid_core::units::bytes_usize;

pub(crate) use self::{asked::Asked, shown::Shown};

const VERSION_BYTES: usize = 12;

// The last version in which a server that asks for no password doesn't say
// that the client is welcome.
const SILENT_VERSION: &[u8] = b"RFB 003.007\n";

const FENCE: u8 = 248;

// Every encoding of pictures that passes has a length that shows without
// reading the picture.
const RAW: i32 = 0;

const COPY_RECTANGLE: i32 = 1;

const ZRLE: i32 = 16;

const DESKTOP_SIZE: i32 = -223;

const LAST_RECTANGLE: i32 = -224;

const CURSOR: i32 = -239;

const DESKTOP_NAME: i32 = -307;

const EXTENDED_DESKTOP_SIZE: i32 = -308;

const FENCES: i32 = -312;

const CONTINUOUS_UPDATES: i32 = -313;

fn is_followed(encoding: i32) -> bool {
    matches!(
        encoding,
        RAW | COPY_RECTANGLE
            | ZRLE
            | DESKTOP_SIZE
            | LAST_RECTANGLE
            | CURSOR
            | DESKTOP_NAME
            | EXTENDED_DESKTOP_SIZE
            | FENCES
            | CONTINUOUS_UPDATES
            // How good pictures are, and how far they are compressed.
            | -32..=-23
            | -256..=-247
    )
}

// The length of the message with a clipboard of `length`, which is negative for
// an extended one.
fn cut_text_bytes(length: [u8; 4]) -> usize {
    let text = i32::from_be_bytes(length).unsigned_abs();
    8 + bytes_usize(u64::from(text))
}

#[cfg(test)]
mod tests;
