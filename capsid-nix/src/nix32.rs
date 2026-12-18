// Nix32 (`protocols/nix32.md`): base 32 with its own alphabet, written from
// the last byte to the first.

use crate::{Error, Result};

const ALPHABET: &[u8; 32] = b"0123456789abcdfghijklmnpqrsvwxyz";

pub(crate) fn encoded_len(bytes: usize) -> usize {
    (bytes * 8).div_ceil(5)
}

pub(crate) fn encode(bytes: &[u8]) -> String {
    let len = encoded_len(bytes.len());
    (0..len)
        .rev()
        .map(|n| {
            let bit = n * 5;
            let (index, shift) = (bit / 8, bit % 8);
            let low = u16::from(bytes[index]) >> shift;
            let high = bytes
                .get(index + 1)
                .map_or(0, |&byte| u16::from(byte) << (8 - shift));
            char::from(ALPHABET[usize::from((low | high) & 0x1f)])
        })
        .collect()
}

pub(crate) fn decode(text: &str, bytes: usize) -> Result<Vec<u8>> {
    if text.len() != encoded_len(bytes) {
        return Err(Error::invalid(format!(
            "{text:?} is not {bytes} bytes in nix32"
        )));
    }

    let mut decoded = vec![0_u8; bytes];
    for (n, character) in text.bytes().rev().enumerate() {
        let digit = ALPHABET
            .iter()
            .zip(0_u16..)
            .find_map(|(&c, digit)| (c == character).then_some(digit))
            .ok_or_else(|| Error::invalid(format!("{text:?} is not nix32")))?;
        let bit = n * 5;
        let (index, shift) = (bit / 8, bit % 8);
        let [low, carry] = (digit << shift).to_le_bytes();
        decoded[index] |= low;
        match decoded.get_mut(index + 1) {
            Some(next) => *next |= carry,
            None if carry != 0 => {
                return Err(Error::invalid(format!("{text:?} has bits past its length")));
            }
            None => {}
        }
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nix32_round_trips_and_refuses_what_is_not_nix32() {
        for bytes in [vec![], vec![0xff], vec![1, 2, 3, 4, 5], (0..=31).collect()] {
            let text = encode(&bytes);
            assert_eq!(decode(&text, bytes.len()).ok(), Some(bytes));
        }

        assert!(decode("e", 0).is_err());
        assert!(decode("0e", 1).is_err());
        assert!(decode("z0", 1).is_err());
    }
}
