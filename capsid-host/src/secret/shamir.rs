use std::{fmt, iter, str::FromStr};

use aws_lc_rs::rand;
use zeroize::Zeroizing;

use crate::error::{Error, Result};

pub(crate) const MAX_SHARES: u8 = 16;

// The longest share text accepted, in hex digits, far above a key's share.
pub const MAX_SHARE_TEXT: usize = 1024;

const HEX: &[u8; 16] = b"0123456789abcdef";

// One share of a secret split with Shamir's scheme over GF(256): the x
// coordinate, and the polynomials' values there, one per secret byte.
#[derive(Clone)]
pub struct Share {
    index: u8,
    values: Zeroizing<Vec<u8>>,
}

impl fmt::Debug for Share {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Share({}, [redacted])", self.index)
    }
}

impl Share {
    pub fn index(&self) -> u8 {
        self.index
    }

    // The share as hex: the index, then the values.
    pub fn encode(&self) -> Zeroizing<String> {
        let mut text = Zeroizing::new(String::with_capacity(2 + 2 * self.values.len()));
        for byte in iter::once(&self.index).chain(self.values.iter()) {
            text.push(char::from(HEX[usize::from(byte >> 4)]));
            text.push(char::from(HEX[usize::from(byte & 0xf)]));
        }
        text
    }
}

impl FromStr for Share {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        let text = text.trim();
        if text.len() < 4 || !text.len().is_multiple_of(2) || text.len() > MAX_SHARE_TEXT {
            return Err(Error::invalid("a share is an even number of hex digits"));
        }

        let mut bytes = Zeroizing::new(Vec::with_capacity(text.len() / 2));
        for pair in text.as_bytes().chunks(2) {
            bytes.push(nibble(pair[0])? << 4 | nibble(pair[1])?);
        }

        if bytes[0] == 0 {
            return Err(Error::invalid("a share's index is never zero"));
        }
        Ok(Self {
            index: bytes[0],
            values: Zeroizing::new(bytes[1..].to_vec()),
        })
    }
}

fn nibble(digit: u8) -> Result<u8> {
    match digit {
        b'0'..=b'9' => Ok(digit - b'0'),
        b'a'..=b'f' => Ok(digit - b'a' + 10),
        b'A'..=b'F' => Ok(digit - b'A' + 10),
        _ => Err(Error::invalid("a share is hex digits")),
    }
}

// Splits `secret` into `shares` shares, any `threshold` of which rebuild it.
pub fn split(secret: &[u8], shares: u8, threshold: u8) -> Result<Vec<Share>> {
    if secret.is_empty() || threshold == 0 || threshold > shares || shares > MAX_SHARES {
        return Err(Error::invalid(format!(
            "a split needs 1 to {MAX_SHARES} shares and a threshold between 1 and the share count"
        )));
    }

    let mut coefficients = Zeroizing::new(vec![0; secret.len() * usize::from(threshold - 1)]);
    // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
    rand::fill(&mut coefficients).map_err(|_| Error::internal("share generation failed"))?;
    Ok((1..=shares)
        .map(|index| {
            let values = secret
                .iter()
                .enumerate()
                .map(|(position, &constant)| {
                    let higher = &coefficients[position * usize::from(threshold - 1)..]
                        [..usize::from(threshold - 1)];
                    // Horner's rule from the highest coefficient down.
                    let sum = higher
                        .iter()
                        .rev()
                        .fold(0, |sum, &coefficient| multiply(sum, index) ^ coefficient);
                    multiply(sum, index) ^ constant
                })
                .collect();
            Share {
                index,
                values: Zeroizing::new(values),
            }
        })
        .collect())
}

// Rebuilds a secret from shares by Lagrange interpolation at zero. Fewer
// shares than the threshold give an unrelated value, which the caller detects
// by opening something sealed under the secret.
pub fn combine(shares: &[Share]) -> Result<Zeroizing<Vec<u8>>> {
    let Some(first) = shares.first() else {
        return Err(Error::invalid("no shares to combine"));
    };
    let length = first.values.len();
    for (position, share) in shares.iter().enumerate() {
        if share.values.len() != length
            || shares[..position]
                .iter()
                .any(|other| other.index == share.index)
        {
            return Err(Error::invalid("shares differ in length or repeat an index"));
        }
    }

    let mut secret = Zeroizing::new(vec![0; length]);
    for share in shares {
        let weight = shares
            .iter()
            .filter(|other| other.index != share.index)
            .fold(1, |product, other| {
                multiply(product, divide(other.index, other.index ^ share.index))
            });
        for (byte, value) in secret.iter_mut().zip(share.values.iter()) {
            *byte ^= multiply(*value, weight);
        }
    }
    Ok(secret)
}

// Multiplication in GF(256) with the AES polynomial x^8 + x^4 + x^3 + x + 1.
fn multiply(mut a: u8, mut b: u8) -> u8 {
    let mut product = 0;
    while b != 0 {
        if b & 1 != 0 {
            product ^= a;
        }

        let carry = a & 0x80 != 0;
        a <<= 1;
        if carry {
            a ^= 0x1b;
        }

        b >>= 1;
    }
    product
}

// a / b for nonzero b, as a * b^254.
fn divide(a: u8, b: u8) -> u8 {
    let mut inverse = 1;
    for _ in 0..254 {
        inverse = multiply(inverse, b);
    }
    multiply(a, inverse)
}
