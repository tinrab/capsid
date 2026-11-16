use super::*;

fn layer(records: &[(&str, &[u8])], kind: u8, declared: u64) -> io::Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    builder.append_pax_extensions(records.iter().copied())?;
    let mut header = tar::Header::new_gnu();
    header.set_path("payload")?;
    header.set_mode(0o644);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    header.set_entry_type(tar::EntryType::new(kind));
    header.set_size(declared);
    header.set_cksum();
    builder.get_mut().extend_from_slice(header.as_bytes());
    if kind == b'0' {
        builder.get_mut().extend_from_slice(b"works");
        builder.get_mut().extend_from_slice(&[0; 507]);
    }
    builder.into_inner()
}

fn verify(bytes: &[u8]) -> Result<(), ImageError> {
    let digest = ContentDigest::read(bytes)?.to_string();
    verify_layer(bytes, &digest, &ImageLimits::default(), &mut 0, &mut 0)
}

#[test]
fn test_binary_pax_values_do_not_hide_following_size_or_owner_overrides()
-> Result<(), Box<dyn std::error::Error>> {
    let bytes = layer(
        &[
            ("SCHILY.xattr.user.binary", b"\0\n\xff=value\n"),
            ("uid", b"1001"),
            ("gid", b"1002"),
            ("size", b"5"),
            ("mtime", b"-0.5"),
        ],
        b'0',
        0,
    )?;
    verify(&bytes)?;
    Ok(())
}

#[test]
fn test_diff_id_and_expansion_budget_include_bytes_after_the_end_marker()
-> Result<(), Box<dyn std::error::Error>> {
    let mut bytes = layer(&[], b'0', 5)?;
    let old_digest = ContentDigest::read(bytes.as_slice())?.to_string();
    bytes.extend_from_slice(b"trailing bytes are part of the DiffID");
    assert!(
        verify_layer(
            &bytes[..],
            &old_digest,
            &ImageLimits::default(),
            &mut 0,
            &mut 0
        )
        .is_err()
    );
    verify(&bytes)?;
    let limits = ImageLimits {
        expanded_bytes: bytes.len() as u64 - 1,
        ..ImageLimits::default()
    };
    let digest = ContentDigest::read(bytes.as_slice())?.to_string();
    assert!(verify_layer(&bytes[..], &digest, &limits, &mut 0, &mut 0).is_err());
    Ok(())
}

#[test]
fn test_unsupported_metadata_is_rejected_instead_of_silently_dropped()
-> Result<(), Box<dyn std::error::Error>> {
    for key in [
        "SCHILY.fflags",
        "SCHILY.acl.access",
        "LIBARCHIVE.xattr.user.label",
        "SCHILY.xattr.security.selinux",
        "SCHILY.xattr.trusted.overlay.opaque",
        "SCHILY.xattr.system.unsupported",
        "SCHILY.xattr.user.",
        "MSWINDOWS.fileattr",
        "LIBARCHIVE.creationtime",
        "VENDOR.required",
        "GNU.sparse.map",
    ] {
        let error = verify(&layer(&[(key, b"required")], b'0', 5)?)
            .err()
            .ok_or("unsupported metadata was accepted")?;
        assert!(matches!(error, ImageError::Invalid(_)), "{key}: {error}");
        assert!(error.to_string().contains(key), "{key}: {error}");
    }
    Ok(())
}

#[test]
fn test_timestamps_reject_loss_of_precision_or_range_before_umoci()
-> Result<(), Box<dyn std::error::Error>> {
    for value in [
        "-2147483648",
        "9223372036.854775807",
        "-0.5",
        "0.000000001000",
        "+1.",
    ] {
        verify(&layer(&[("mtime", value.as_bytes())], b'0', 5)?)?;
    }
    for value in [
        "-2147483648.000000001",
        "9223372036.854775808",
        "1.0000000001",
        "1.1no",
        "18446744073709551616",
        "--1",
        "NaN",
    ] {
        assert!(
            verify(&layer(&[("mtime", value.as_bytes())], b'0', 5)?).is_err(),
            "{value}"
        );
    }
    Ok(())
}

#[test]
fn test_ambiguous_and_invalid_numeric_pax_records_are_rejected()
-> Result<(), Box<dyn std::error::Error>> {
    for records in [
        vec![("uid", &b"1"[..]), ("uid", &b"2"[..])],
        vec![("uid", &b"4294967295"[..])],
        vec![("gid", &b"-1"[..])],
        vec![("size", &b"+5"[..])],
        vec![("uid", &b"1not-a-number"[..])],
    ] {
        assert!(verify(&layer(&records, b'0', 5)?).is_err(), "{records:?}");
    }
    Ok(())
}

#[test]
fn test_unsupported_capability_revisions_are_explicit_failures()
-> Result<(), Box<dyn std::error::Error>> {
    let mut v2 = [0; 20];
    v2[3] = 2;
    verify(&layer(
        &[("SCHILY.xattr.security.capability", &v2)],
        b'0',
        5,
    )?)?;
    for value in [&[0; 12][..], &[0; 24][..], &[0; 20][..]] {
        let error = verify(&layer(
            &[("SCHILY.xattr.security.capability", value)],
            b'0',
            5,
        )?)
        .err()
        .ok_or("unsupported capability encoding was accepted")?;
        assert!(error.to_string().contains("capability encoding"), "{error}");
    }
    Ok(())
}

#[test]
fn test_unsupported_entry_types_fail_before_materialization()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in *b"7gsS" {
        let error = verify(&layer(&[], kind, 0)?)
            .err()
            .ok_or("unsupported type was accepted")?;
        assert!(matches!(error, ImageError::Invalid(_)), "{kind}: {error}");
    }
    Ok(())
}

#[test]
fn test_extension_size_is_bounded_before_reading_its_payload()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in *b"xgLK" {
        let bytes = layer(&[], kind, crate::archive::MAX_HEADER_BYTES + 1)?;
        let error = verify(&bytes)
            .err()
            .ok_or("oversized extension was accepted")?;
        assert!(
            error.to_string().contains("metadata byte limit"),
            "{kind}: {error}"
        );
    }
    Ok(())
}
