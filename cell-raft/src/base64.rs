//! Standard base64, used to carry binary changesets in JSON commands.

use std::io;

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub(crate) fn encode(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let value = chunk.iter().enumerate().fold(0u32, |value, (index, byte)| {
            value | u32::from(*byte) << (16 - 8 * index)
        });
        for index in 0..4 {
            if index <= chunk.len() {
                output.push(char::from(
                    ALPHABET[(value >> (18 - 6 * index) & 63) as usize],
                ));
            } else {
                output.push('=');
            }
        }
    }
    output
}

pub(crate) fn decode(text: &str) -> io::Result<Vec<u8>> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid base64");
    if !text.len().is_multiple_of(4) {
        return Err(invalid());
    }
    let mut output = Vec::with_capacity(text.len() / 4 * 3);
    for chunk in text.as_bytes().chunks(4) {
        let padding = chunk.iter().rev().take_while(|byte| **byte == b'=').count();
        if padding > 2 {
            return Err(invalid());
        }
        let mut value = 0u32;
        for (index, byte) in chunk.iter().enumerate() {
            let digit = if index >= 4 - padding {
                0
            } else {
                ALPHABET
                    .iter()
                    .position(|candidate| candidate == byte)
                    .ok_or_else(invalid)? as u32
            };
            value |= digit << (18 - 6 * index);
        }
        let bytes = value.to_be_bytes();
        output.extend_from_slice(&bytes[1..4 - padding]);
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    #[test]
    fn round_trips_every_length() {
        for length in 0..64 {
            let bytes: Vec<u8> = (0..length).map(|value| (value * 37) as u8).collect();
            assert_eq!(super::decode(&super::encode(&bytes)).ok(), Some(bytes));
        }
        assert_eq!(super::encode(b"Man"), "TWFu");
        assert_eq!(super::encode(b"Ma"), "TWE=");
        assert!(super::decode("abc").is_err());
    }
}
