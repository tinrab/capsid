use std::{
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
    path::Path,
};

use capsid_core::testing::Result;
use capsid_model::checkpoint::Artifact;
use capsid_protocol::ContentDigest;

use crate::{
    EXTENT_BYTES,
    extent::{DATA, HOLE},
    read_extent,
    staging::Staging,
};

fn sparse(path: &Path, size: u64, writes: &[(u64, &[u8])]) -> Result<Artifact> {
    let mut file = File::create(path)?;
    for (offset, bytes) in writes {
        file.seek(SeekFrom::Start(*offset))?;
        file.write_all(bytes)?;
    }
    file.set_len(size)?;
    let bytes = fs::read(path)?;
    Ok(Artifact {
        size_bytes: capsid_core::len_u64(bytes.len()),
        digest: ContentDigest::of(&bytes),
    })
}

fn copy(source: &Path, staging: &Staging, name: &str, size: u64) -> Result<(usize, usize)> {
    let (mut offset, mut requests, mut carried) = (0, 0, 0);
    while offset < size {
        let reply = read_extent(source, offset)?;
        carried += reply.len();
        offset = staging.write(name, offset, &reply)?;
        requests += 1;
    }
    Ok((requests, carried))
}

#[test]
fn test_sparse_files_travel_as_their_data_and_publish_once_verified() -> Result {
    let (source, target) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let size = 8 * capsid_core::len_u64(EXTENT_BYTES);
    let memory = sparse(
        &source.path().join("memory"),
        size,
        &[
            (3, b"lead"),
            (5 * capsid_core::len_u64(EXTENT_BYTES), b"middle"),
        ],
    )?;
    // A file that ends in data after a hole, and one that is all hole.
    let tail = sparse(&source.path().join("tail"), size, &[(size - 4, b"tail")])?;
    let empty = sparse(&source.path().join("empty"), size, &[])?;
    let files = vec![
        ("memory".to_owned(), memory.clone()),
        ("tail".to_owned(), tail.clone()),
        ("empty".to_owned(), empty.clone()),
    ];
    let staging = Staging::create(target.path().join("files/.stage"), files)?;
    let (requests, carried) = copy(&source.path().join("memory"), &staging, "memory", size)?;
    assert!(requests <= 8 && carried < 3 * EXTENT_BYTES);
    copy(&source.path().join("tail"), &staging, "tail", size)?;
    copy(&source.path().join("empty"), &staging, "empty", size)?;
    let published = target.path().join("done");
    staging.publish(&published, &[("manifest.json", b"{}")])?;
    for name in ["memory", "tail", "empty"] {
        assert_eq!(
            fs::read(published.join(name))?,
            fs::read(source.path().join(name))?
        );
    }
    assert_eq!(fs::read(published.join("manifest.json"))?, b"{}");
    assert!(!target.path().join("files/.stage").exists());
    Ok(())
}

#[test]
fn test_a_file_that_differs_from_its_manifest_is_never_published() -> Result {
    let (source, target) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let actual = sparse(&source.path().join("disk"), 4096, &[(0, b"actual")])?;
    let claimed = Artifact {
        digest: ContentDigest::of(b"something else"),
        ..actual
    };
    let staging = Staging::create(
        target.path().join("files/.stage"),
        vec![("disk".to_owned(), claimed)],
    )?;
    copy(&source.path().join("disk"), &staging, "disk", 4096)?;
    let published = target.path().join("done");
    assert!(staging.publish(&published, &[]).is_err());
    assert!(!published.exists());
    Ok(())
}

#[test]
fn test_replies_outside_the_file_or_its_manifest_are_refused() -> Result {
    let target = tempfile::tempdir()?;
    let artifact = Artifact {
        size_bytes: 16,
        digest: ContentDigest::of(b""),
    };
    let staging = Staging::create(
        target.path().join("files/.stage"),
        vec![("disk".to_owned(), artifact)],
    )?;
    let mut long = vec![DATA];
    long.extend_from_slice(&[1; 17]);
    assert!(staging.write("disk", 0, &long).is_err());
    assert!(staging.write("other", 0, &[DATA, 1]).is_err());
    let mut hole = vec![HOLE];
    hole.extend_from_slice(&0_u64.to_le_bytes());
    assert!(staging.write("disk", 0, &hole).is_err());
    assert!(Staging::open(target.path().join("files/.missing"), Vec::new()).is_err());
    Ok(())
}
