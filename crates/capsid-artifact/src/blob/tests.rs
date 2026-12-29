use std::{collections::BTreeSet, fs, time::Duration};

use capsid_core::{len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{ProjectId, UploadId};
use capsid_protocol::ContentDigest;

use super::*;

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
fn test_a_check_moves_a_damaged_copy_out_of_the_way() -> Result {
    let (_directory, _root, blobs) = blobs()?;
    let upload = UploadId::new();
    blobs.append(upload, 0, b"content", 100)?;
    let (digest, bytes) = blobs.finish(upload)?;
    assert!(blobs.check(&digest)?);

    let path = blobs.path(&digest);
    fs::remove_file(&path)?;
    fs::write(&path, b"cantent")?;
    assert!(!blobs.check(&digest)?);
    assert_eq!(blobs.held(&digest, bytes)?, 0);
    assert_eq!(fs::read(blobs.damaged(&digest))?, b"cantent");
    assert!(!blobs.check(&digest)?);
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
