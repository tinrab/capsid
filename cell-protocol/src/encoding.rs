use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serializer, de::Error};

pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&STANDARD.encode(bytes))
}

pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    let text = String::deserialize(deserializer)?;
    STANDARD.decode(text).map_err(D::Error::custom)
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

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
}
