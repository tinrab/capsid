#![expect(
    clippy::unwrap_used,
    reason = "in-memory test fixtures must be well formed"
)]

use capsid_core::len_u64;

use super::*;
use crate::conversion::to_usize;

fn header(kind: u8, size: u64) -> tar::Header {
    let mut header = tar::Header::new_gnu();
    header.set_path("payload").unwrap();
    header.set_entry_type(tar::EntryType::new(kind));
    header.set_size(size);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    header.set_cksum();
    header
}

fn append(bytes: &mut Vec<u8>, kind: u8, body: &[u8]) {
    bytes.extend_from_slice(header(kind, len_u64(body.len())).as_bytes());
    bytes.extend_from_slice(body);
    bytes.resize(bytes.len().next_multiple_of(512), 0);
}

fn pax(records: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    builder
        .append_pax_extensions(records.iter().copied())
        .unwrap();
    let bytes = builder.into_inner().unwrap();
    let size = to_usize(
        tar::Header::from_byte_slice(&bytes[..512])
            .entry_size()
            .unwrap(),
        "pax size",
    )
    .unwrap();
    bytes[512..512 + size].to_vec()
}

#[test]
fn test_binary_values_and_overrides_survive_intermediate_gnu_extensions() {
    for base_size in [0, 1, 5] {
        let mut bytes = Vec::new();
        append(
            &mut bytes,
            b'x',
            &pax(&[
                ("SCHILY.xattr.user.binary", b"\0\n\xff=value\n"),
                ("uid", b"1001"),
                ("gid", b"1002"),
                ("size", b"5"),
                ("path", b"pax-name"),
                ("linkpath", b"pax-link"),
            ]),
        );
        append(&mut bytes, b'L', b"gnu-name\0");
        append(&mut bytes, b'K', b"gnu-link\0");
        bytes.extend_from_slice(header(b'0', base_size).as_bytes());
        bytes.extend_from_slice(b"works");
        bytes.resize(bytes.len().next_multiple_of(512), 0);
        append(&mut bytes, b'0', b"next");
        let mut seen = 0;
        visit(&mut bytes.as_slice(), |entry, body| {
            let mut payload = Vec::new();
            body.read_to_end(&mut payload).unwrap();
            if seen == 0 {
                assert_eq!(entry.path.as_ref(), b"gnu-name");
                assert_eq!(
                    (entry.header.uid().unwrap(), entry.header.gid().unwrap()),
                    (1001, 1002)
                );
                assert_eq!(entry.pax[0].value, b"\0\n\xff=value\n");
                assert_eq!(entry.size, 5);
                assert_eq!(payload, b"works");
            } else {
                assert_eq!(entry.path.as_ref(), b"payload");
                assert_eq!(payload, b"next");
                assert!(entry.pax.is_empty());
            }
            seen += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, 2);
    }
}

#[test]
fn test_malformed_pax_never_resumes_inside_a_value() {
    for bytes in [
        &b"0 x=y\n"[..],
        b"1 x=y\n",
        b"+6 a=\n",
        b"999 a=\n8 uid=1\n",
        b"999999999999999999999999999999 a=b\n",
        b"7 a=b!",
        b"6 =ab\n",
        b"8 a\0=b\n",
        b"8 uid=1\n8 uid=2\n",
    ] {
        let mut archive = Vec::new();
        append(&mut archive, b'x', bytes);
        append(&mut archive, b'0', b"ignored");
        let mut visited = false;
        assert!(
            visit(&mut archive.as_slice(), |_, _| {
                visited = true;
                Ok(())
            })
            .is_err(),
            "{bytes:?}"
        );
        assert!(!visited);
    }
}

#[test]
fn test_extensions_are_bounded_before_payload_reads() {
    for kind in *b"xgLK" {
        let bytes = header(kind, MAX_HEADER_BYTES + 1);
        let error = visit(&mut bytes.as_bytes().as_slice(), |_, _| {
            panic!("oversized entry visited")
        })
        .unwrap_err();
        assert!(
            error.to_string().contains("metadata byte limit"),
            "{kind}: {error}"
        );
    }
}

#[test]
fn test_repeated_and_orphaned_extensions_are_rejected() {
    for kind in *b"xLK" {
        let body = if kind == b'x' {
            pax(&[("path", b"name")])
        } else {
            b"name\0".to_vec()
        };
        for duplicate in [false, true] {
            let mut bytes = Vec::new();
            append(&mut bytes, kind, &body);
            if duplicate {
                append(&mut bytes, kind, &body);
                append(&mut bytes, b'0', b"works");
            }
            assert!(
                visit(&mut bytes.as_slice(), |_, _| panic!(
                    "invalid extension visited"
                ))
                .is_err()
            );
        }
    }
}

#[test]
fn test_partially_read_bodies_are_drained_before_the_next_header() {
    let mut bytes = Vec::new();
    append(&mut bytes, b'0', b"first");
    append(&mut bytes, b'0', b"second");
    let mut first_bytes = Vec::new();
    visit(&mut bytes.as_slice(), |_, body| {
        let mut byte = [0];
        body.read_exact(&mut byte).unwrap();
        first_bytes.push(byte[0]);
        Ok(())
    })
    .unwrap();
    assert_eq!(first_bytes, b"fs");
}

#[test]
fn test_truncated_headers_bodies_and_padding_are_rejected() {
    let mut complete = Vec::new();
    append(&mut complete, b'0', b"hello");
    for length in [1, 511, 512, 514, 517, 1023] {
        assert!(
            visit(&mut &complete[..length], |_, _| Ok(())).is_err(),
            "{length}"
        );
    }
    visit(&mut complete.as_slice(), |_, _| Ok(())).unwrap();
    let mut extension = Vec::new();
    append(&mut extension, b'x', &pax(&[("path", b"name")]));
    assert!(visit(&mut &extension[..515], |_, _| Ok(())).is_err());
}

#[test]
fn test_checksum_errors_and_size_overflow_are_rejected() {
    let mut bad = header(b'0', 0);
    bad.as_mut_bytes()[0] ^= 1;
    assert!(
        visit(&mut bad.as_bytes().as_slice(), |_, _| Ok(()))
            .unwrap_err()
            .to_string()
            .contains("checksum")
    );
    let huge = header(b'0', u64::MAX);
    assert!(
        visit(&mut huge.as_bytes().as_slice(), |_, _| Ok(()))
            .unwrap_err()
            .to_string()
            .contains("overflow")
    );
    assert!(next_offset(u64::MAX - 511, 0).is_err());
}

#[test]
fn test_short_and_interrupted_reads_preserve_end_markers_and_trailing_bytes() {
    struct Chunks<'a> {
        bytes: &'a [u8],

        interrupt: bool,
    }

    impl Read for Chunks<'_> {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            self.interrupt = !self.interrupt;
            if self.interrupt {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let size = output.len().min(3);
            self.bytes.read(&mut output[..size])
        }
    }
    let mut bytes = Vec::new();
    append(&mut bytes, b'0', b"hello");
    bytes.extend_from_slice(&[0; 512]);
    bytes.extend_from_slice(b"trailing");
    let mut source = Chunks {
        bytes: &bytes,
        interrupt: false,
    };
    let mut seen = 0;
    visit(&mut source, |_, _| {
        seen += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(seen, 1);
    let mut remaining = Vec::new();
    source.read_to_end(&mut remaining).unwrap();
    assert_eq!(remaining, b"trailing");
}

#[test]
fn test_old_ustar_and_gnu_headers_keep_byte_paths() {
    for mut header in [
        tar::Header::new_old(),
        tar::Header::new_ustar(),
        tar::Header::new_gnu(),
    ] {
        header.as_old_mut().name[..2].copy_from_slice(b"\xffa");
        header.set_size(0);
        header.set_cksum();
        visit(&mut header.as_bytes().as_slice(), |entry, _| {
            assert_eq!(entry.path.as_ref(), b"\xffa");
            Ok(())
        })
        .unwrap();
    }
}
