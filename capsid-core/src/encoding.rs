use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serializer, de::Error};

const HEX: &[u8; 16] = b"0123456789abcdef";

const PEM_LINE: usize = 64;

pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&STANDARD.encode(bytes))
}

pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    let text = String::deserialize(deserializer)?;
    STANDARD.decode(text).map_err(D::Error::custom)
}

pub fn hex(bytes: &[u8]) -> String {
    // Sized up front so that no copy of a secret stays behind in a smaller buffer.
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(char::from(HEX[usize::from(byte >> 4)]));
        text.push(char::from(HEX[usize::from(byte & 0xf)]));
    }
    text
}

// `der` as a PEM block labeled `label`, such as `PUBLIC KEY`.
pub fn pem(label: &str, der: &[u8]) -> String {
    let encoded = STANDARD.encode(der);
    let mut pem = format!("-----BEGIN {label}-----\n");
    for line in encoded.as_bytes().chunks(PEM_LINE) {
        pem.push_str(&String::from_utf8_lossy(line));
        pem.push('\n');
    }

    pem.push_str(&format!("-----END {label}-----\n"));
    pem
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use super::hex;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Bytes {
        #[serde(with = "super")]
        value: Vec<u8>,
    }

    #[test]
    fn test_bytes_round_trip_as_base64_text() {
        let bytes = Bytes {
            value: b"/raw-\xff".to_vec(),
        };
        let json = serde_json::to_value(&bytes).unwrap_or_default();
        assert_eq!(json, serde_json::json!({"value": "L3Jhdy3/"}));
        assert_eq!(serde_json::from_value::<Bytes>(json).ok(), Some(bytes));
    }

    #[test]
    fn test_hex_writes_two_lowercase_digits_for_each_byte() {
        assert_eq!(hex(&[0x00, 0x0f, 0xa5, 0xff]), "000fa5ff");
    }
}
