use std::{collections::BTreeSet, fs, time::Duration};

use capsid_core::{Category, len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{ProjectId, UploadId};
use capsid_protocol::ContentDigest;

use super::*;

fn refusal<T>(result: capsid_error::Result<T>) -> Option<Category> {
    result.err().map(|error| error.category())
}

fn blobs() -> Result<(tempfile::TempDir, StateRoot, Blobs)> {
    let directory = tempfile::tempdir()?;
    let root = StateRoot::new(directory.path());
    let blobs = Blobs::of(&root, ProjectId::DEFAULT);
    Ok((directory, root, blobs))
}

#[test]
fn test_pieces_under_a_digest_resume_and_check_the_content() -> Result {
    let (_directory, _root, blobs) = blobs()?;
    let content = b"hello, buckets";
    let mut piece = Piece {
        digest: ContentDigest::of(content),
        bytes: len_u64(content.len()),
        offset: 0,
    };
    assert_eq!(blobs.receive(&piece, &content[..5])?, 5);
    assert_eq!(blobs.held(&piece.digest, piece.bytes)?, 5);
    // A piece sent again from an old offset learns where to go on from.
    assert_eq!(blobs.receive(&piece, &content[..5])?, 5);
    piece.offset = 5;
    assert_eq!(blobs.receive(&piece, &content[5..])?, piece.bytes);
    assert!(blobs.holds(&piece.digest));
    assert_eq!(blobs.read(&piece.digest, 7, 100)?, &content[7..]);

    let wrong = Piece {
        digest: ContentDigest::of(b"other"),
        bytes: 5,
        offset: 0,
    };
    assert!(blobs.receive(&wrong, b"bytes").is_err());
    assert!(!blobs.holds(&wrong.digest));
    Ok(())
}

#[test]
fn test_uploads_are_named_by_their_digest_when_they_finish() -> Result {
    let (_directory, _root, blobs) = blobs()?;
    let upload = UploadId::new();
    assert_eq!(blobs.append(upload, 0, b"part one, ", 100)?, 10);
    assert_eq!(
        refusal(blobs.append(upload, 3, b"x", 100)),
        Some(Category::Conflict)
    );
    assert_eq!(blobs.append(upload, 10, b"part two", 100)?, 18);
    let (digest, bytes) = blobs.finish(upload)?;
    assert_eq!(digest, ContentDigest::of(b"part one, part two"));
    assert_eq!(bytes, 18);
    assert!(blobs.holds(&digest));
    assert_eq!(refusal(blobs.finish(upload)), Some(Category::NotFound));

    let big = UploadId::new();
    assert_eq!(
        refusal(blobs.append(big, 0, b"too long", 4)),
        Some(Category::QuotaExceeded)
    );
    Ok(())
}

#[test]
fn test_parts_join_in_order() -> Result {
    let (_directory, _root, blobs) = blobs()?;
    let mut parts = Vec::new();
    for part in [&b"first "[..], b"second"] {
        let upload = UploadId::new();
        blobs.append(upload, 0, part, 100)?;
        parts.push(blobs.finish(upload)?.0);
    }

    let (digest, bytes) = blobs.join(UploadId::new(), &parts, 100)?;
    assert_eq!(digest, ContentDigest::of(b"first second"));
    assert_eq!(bytes, 12);
    assert!(blobs.join(UploadId::new(), &parts, 5).is_err());
    let missing = [ContentDigest::of(b"missing")];
    assert_eq!(
        refusal(blobs.join(UploadId::new(), &missing, 100)),
        Some(Category::NotFound)
    );
    Ok(())
}

#[test]
fn test_the_sweep_drops_only_stale_blobs_the_leader_named() -> Result {
    let (_directory, root, blobs) = blobs()?;
    let mut held = Vec::new();
    for content in [&b"named"[..], b"unnamed"] {
        let upload = UploadId::new();
        blobs.append(upload, 0, content, 100)?;
        held.push(blobs.finish(upload)?.0);
    }

    let given_up = UploadId::new();
    blobs.append(given_up, 0, b"half", 100)?;
    assert_eq!(stale(&root, SWEEP_GRACE)?, Vec::new());
    let mut old = stale(&root, Duration::ZERO)?;
    old.sort();
    let mut expected: Vec<HeldBlob> = held
        .iter()
        .map(|digest| HeldBlob {
            project: ProjectId::DEFAULT,
            digest: digest.clone(),
        })
        .collect();
    expected.sort();
    assert_eq!(old, expected);

    let dropped = BTreeSet::from([HeldBlob {
        project: ProjectId::DEFAULT,
        digest: held[1].clone(),
    }]);
    sweep(&root, &dropped, SWEEP_GRACE)?;
    assert!(blobs.holds(&held[1]));
    sweep(&root, &dropped, Duration::ZERO)?;
    assert!(blobs.holds(&held[0]));
    assert!(!blobs.holds(&held[1]));
    assert!(!blobs.touch(&held[1])?);
    assert!(blobs.touch(&held[0])?);
    assert_eq!(
        fs::read_dir(root.buckets_of(ProjectId::DEFAULT).uploads())?.count(),
        0
    );
    Ok(())
}
