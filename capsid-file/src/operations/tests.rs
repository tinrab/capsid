use std::{fmt::Debug, fs as std_fs, os::unix::fs::symlink};

use capsid_core::testing;

use super::*;

const CREATE: Opening = Opening {
    create: true,
    truncate: false,
    mode: None,
};

const TRUNCATE: Opening = Opening {
    create: false,
    truncate: true,
    mode: None,
};

fn category<T: Debug>(result: Result<T>) -> Category {
    match result {
        Ok(value) => panic!("the operation should fail, and gave {value:?}"),
        Err(error) => error.category(),
    }
}

#[test]
fn test_files_are_written_read_and_listed_inside_the_root() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let root = Root::open(directory.path())?;
    write(&root, "/notes.txt", 0, b"hello", CREATE, None)?;
    write(&root, "/notes.txt", 5, b" world", Opening::default(), None)?;
    // A retried write lands the same bytes again.
    write(&root, "/notes.txt", 5, b" world", Opening::default(), None)?;
    assert_eq!(
        read(&root, "/notes.txt", 0, 64)?,
        (b"hello world".to_vec(), true)
    );
    assert_eq!(read(&root, "/notes.txt", 6, 3)?, (b"wor".to_vec(), false));
    write(&root, "/notes.txt", 0, b"new", TRUNCATE, None)?;
    assert_eq!(read(&root, "/notes.txt", 0, 64)?.0, b"new");
    assert_eq!(
        category(write(&root, "/absent", 0, b"x", Opening::default(), None)),
        Category::NotFound
    );

    let stat = stat(&root, "/notes.txt", false)?;
    assert_eq!(
        (stat.name.as_str(), stat.kind, stat.size),
        ("notes.txt", Kind::File, 3)
    );
    mkdir(&root, "/a/b/c", true, None)?;
    mkdir(&root, "/a/b/c", true, None)?;
    assert_eq!(
        category(mkdir(&root, "/a", false, None)),
        Category::Conflict
    );
    let (entries, next) = list(&root, "/", None)?;
    let names: Vec<_> = entries.iter().map(|entry| entry.name.as_str()).collect();
    assert_eq!((names, next), (vec!["a", "notes.txt"], None));
    let (after, _) = list(&root, "/", Some("a"))?;
    assert_eq!(after.len(), 1);
    Ok(())
}

#[test]
fn test_removes_and_renames_change_only_what_they_name() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let root = Root::open(directory.path())?;
    mkdir(&root, "/tree/deep", true, None)?;
    write(&root, "/tree/deep/file", 0, b"x", CREATE, None)?;
    assert_eq!(
        category(remove(&root, "/tree", false, false)),
        Category::Conflict
    );
    rename(&root, "/tree/deep/file", "/moved")?;
    assert_eq!(read(&root, "/moved", 0, 8)?.0, b"x");
    remove(&root, "/tree", true, false)?;
    assert_eq!(category(stat(&root, "/tree", false)), Category::NotFound);
    assert_eq!(
        category(remove(&root, "/tree", false, false)),
        Category::NotFound
    );
    remove(&root, "/tree", false, true)?;
    Ok(())
}

#[test]
fn test_symlinks_resolve_inside_the_root() -> testing::Result {
    let outside = tempfile::tempdir()?;
    std_fs::write(outside.path().join("secret"), b"outside")?;
    let directory = tempfile::tempdir()?;
    let root = Root::open(directory.path())?;
    symlink(
        outside.path().join("secret"),
        directory.path().join("escape"),
    )?;
    symlink(outside.path(), directory.path().join("away"))?;
    // The link's target names a path that doesn't exist inside the root.
    assert_eq!(category(read(&root, "/escape", 0, 64)), Category::NotFound);
    assert_eq!(stat(&root, "/escape", false)?.kind, Kind::Symlink);
    assert_ne!(
        category(write(&root, "/away/secret", 0, b"x", CREATE, None)),
        Category::Internal
    );
    // A recursive remove takes the link, never what it points to.
    remove(&root, "/away", true, false)?;
    assert_eq!(std_fs::read(outside.path().join("secret"))?, b"outside");
    Ok(())
}

#[test]
fn test_a_set_changes_mode_size_and_times_through_links_inside_the_root() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let root = Root::open(directory.path())?;
    let private = Opening {
        mode: Some(0o600),
        ..CREATE
    };
    write(&root, "/data", 0, b"0123456789", private, None)?;
    assert_eq!(stat(&root, "/data", false)?.mode & 0o777, 0o600);
    symlink("data", directory.path().join("link"))?;
    assert_eq!(stat(&root, "/link", false)?.kind, Kind::Symlink);
    let followed = stat(&root, "/link", true)?;
    assert_eq!(
        (followed.name.as_str(), followed.kind, followed.size),
        ("link", Kind::File, 10)
    );

    let times = Times {
        accessed_ms: 1_000,
        modified_ms: 1_700_000_000_500,
    };
    set(&root, "/link", Some(0o640), Some(4), Some(times))?;
    let changed = stat(&root, "/data", false)?;
    assert_eq!((changed.mode, changed.size), (0o640, 4));
    assert_eq!(changed.modified_ms, 1_700_000_000_500);
    set(&root, "/data", None, Some(8), None)?;
    assert_eq!(read(&root, "/data", 0, 64)?.0, b"0123\0\0\0\0");
    assert_eq!(
        category(set(&root, "/absent", Some(0o600), None, None)),
        Category::NotFound
    );
    Ok(())
}
