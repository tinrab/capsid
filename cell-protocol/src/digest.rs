//! SHA-256 spelling shared by image and file-transfer boundaries.

/// Canonical wire and path identities contain exactly 64 lowercase hex digits.
pub fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Trusted prepared-image manifests historically also accept uppercase hex.
/// This compatibility grammar must not broaden canonical OCI or copy identities.
pub fn is_sha256_hex_case_insensitive(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}
