use std::path::Path;

use capsid_core::testing;

use super::*;

#[test]
fn test_a_crypt_table_names_the_cipher_the_key_and_the_drive() -> testing::Result {
    let key = [0xab; 64];
    let text = parameters(&key, Path::new("/dev/vdd"))?;
    assert_eq!(
        text.as_str(),
        format!("aes-xts-plain64 {} 0 /dev/vdd 0", "ab".repeat(64))
    );
    Ok(())
}

#[test]
fn test_a_request_carries_the_version_sizes_and_name() -> testing::Result {
    let request = Request::create("capsid-volume-0")?;
    assert_eq!(request.0[..4], 4_u32.to_ne_bytes());
    assert_eq!(
        request.0[DATA_SIZE..DATA_SIZE + 4],
        REQUEST_SIZE.to_ne_bytes()
    );
    assert_eq!(
        request.0[DATA_START..DATA_START + 4],
        HEADER_SIZE.to_ne_bytes()
    );
    assert_eq!(&request.0[NAME..NAME + 15], b"capsid-volume-0");
    assert_eq!(request.0[NAME + 15], 0);
    assert!(Request::create("").is_err());
    assert!(Request::create(&"n".repeat(NAME_BYTES)).is_err());
    Ok(())
}

#[test]
fn test_a_minor_number_comes_from_both_parts_of_the_encoding() {
    assert_eq!(minor(0xfd_00), 0);
    assert_eq!(minor(0xfd_05), 5);
    assert_eq!(minor(0x0010_fd07), 0x107);
}

#[test]
fn test_the_header_and_target_match_the_kernel_structs() {
    assert_eq!(size_of::<Header>(), 312);
    assert_eq!(NAME + NAME_BYTES + 129 + 7, HEADER_BYTES);
    assert_eq!(TARGET_TYPE + TARGET_TYPE_BYTES, TARGET_BYTES);
}
