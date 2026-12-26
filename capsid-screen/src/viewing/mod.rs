// A connection that only shows the screen, read in both directions: nothing
// that would use the screen reaches the server, and nothing that someone copied
// reaches the client. `Asked` leaves only what `Shown` can follow, so neither
// has to know what the other saw.
mod asked;
mod shown;

pub(crate) use self::{asked::Asked, shown::Shown};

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

#[cfg(test)]
mod tests;
