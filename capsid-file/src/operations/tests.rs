use std::{
    ffi::OsStr,
    fmt::Debug,
    fs as std_fs,
    os::unix::{ffi::OsStrExt as _, fs::symlink},
};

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

const RECURSIVE: Removal = Removal {
    recursive: true,
    missing_ok: false,
};

const MISSING_OK: Removal = Removal {
    recursive: false,
    missing_ok: true,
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
    let whole = read(&root, "/notes.txt", 0, 64)?;
    assert_eq!(
        (whole.bytes.as_slice(), whole.end),
        (&b"hello world"[..], true)
    );
    let part = read(&root, "/notes.txt", 6, 3)?;
    assert_eq!((part.bytes.as_slice(), part.end), (&b"wor"[..], false));
    write(&root, "/notes.txt", 0, b"new", TRUNCATE, None)?;
    assert_eq!(read(&root, "/notes.txt", 0, 64)?.bytes, b"new");
    assert_eq!(
        category(write(&root, "/absent", 0, b"x", Opening::default(), None)),
        Category::NotFound
    );

    let stat = lstat(&root, "/notes.txt")?;
    assert_eq!(
        (stat.name.as_str(), stat.kind, stat.size),
        ("notes.txt", Kind::File, 3)
    );
    mkdir_all(&root, "/a/b/c", None)?;
    mkdir_all(&root, "/a/b/c", None)?;
    assert_eq!(category(mkdir(&root, "/a", None)), Category::Conflict);
    let page = list(&root, "/", None)?;
    let names: Vec<_> = page
        .entries
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();
    assert_eq!((names, page.next), (vec!["a", "notes.txt"], None));
    Ok(())
}

#[test]
fn test_a_listing_pages_through_names_that_are_not_utf8() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let root = Root::open(directory.path())?;
    let mut expected = Vec::new();
    for lead in [b'a', 0x80, 0xf0, 0xff] {
        for number in 0..200 {
            let mut name = vec![lead];
            name.extend(format!("{number:0200}").into_bytes());
            std_fs::write(directory.path().join(OsStr::from_bytes(&name)), b"")?;
            expected.push(String::from_utf8_lossy(&name).into_owned());
        }
    }
    let (mut listed, mut after, mut pages) = (Vec::new(), None, 0);
    loop {
        let page = list(&root, "/", after.as_deref())?;
        listed.extend(page.entries.into_iter().map(|entry| entry.name));
        pages += 1;
        match page.next {
            Some(next) if pages < 100 => after = Some(next),
            _ => break,
        }
    }
    assert!(pages > 1);
    assert_eq!(listed, expected);
    assert_eq!(
        category(list(&root, "/", Some("no name"))),
        Category::InvalidInput
    );
    Ok(())
}

#[test]
fn test_only_regular_files_are_read_and_written() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let root = Root::open(directory.path())?;
    fs::mknodat(&root, "pipe", FileType::Fifo, Mode::RUSR | Mode::WUSR, 0)?;
    mkdir(&root, "/tree", None)?;
    for path in ["/pipe", "/tree"] {
        // Neither waits for the other end of the pipe.
        assert_eq!(category(read(&root, path, 0, 1)), Category::InvalidInput);
        assert_eq!(
            category(write(&root, path, 0, b"x", Opening::default(), None)),
            Category::InvalidInput
        );
    }
    Ok(())
}

#[test]
fn test_removes_and_renames_change_only_what_they_name() -> testing::Result {
    let directory = tempfile::tempdir()?;
    let root = Root::open(directory.path())?;
    mkdir_all(&root, "/tree/deep", None)?;
    write(&root, "/tree/deep/file", 0, b"x", CREATE, None)?;
    assert_eq!(
        category(remove(&root, "/tree", Removal::default())),
        Category::Conflict
    );
    rename(&root, "/tree/deep/file", "/moved")?;
    assert_eq!(read(&root, "/moved", 0, 8)?.bytes, b"x");
    remove(&root, "/tree", RECURSIVE)?;
    assert_eq!(category(lstat(&root, "/tree")), Category::NotFound);
    assert_eq!(
        category(remove(&root, "/tree", Removal::default())),
        Category::NotFound
    );
    remove(&root, "/tree", MISSING_OK)?;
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
    assert_eq!(lstat(&root, "/escape")?.kind, Kind::Symlink);
    assert_ne!(
        category(write(&root, "/away/secret", 0, b"x", CREATE, None)),
        Category::Internal
    );
    // A recursive remove takes the link, never what it points to.
    remove(&root, "/away", RECURSIVE)?;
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
    assert_eq!(lstat(&root, "/data")?.mode & 0o777, 0o600);
    symlink("data", directory.path().join("link"))?;
    assert_eq!(lstat(&root, "/link")?.kind, Kind::Symlink);
    let followed = stat(&root, "/link")?;
    assert_eq!(
        (followed.name.as_str(), followed.kind, followed.size),
        ("link", Kind::File, 10)
    );

    let times = Times {
        accessed_ms: 1_000,
        modified_ms: 1_700_000_000_500,
    };
    set(&root, "/link", Some(0o640), Some(4), Some(times))?;
    let changed = lstat(&root, "/data")?;
    assert_eq!((changed.mode, changed.size), (0o640, 4));
    assert_eq!(changed.modified_ms, 1_700_000_000_500);
    set(&root, "/data", None, Some(8), None)?;
    assert_eq!(read(&root, "/data", 0, 64)?.bytes, b"0123\0\0\0\0");
    assert_eq!(
        category(set(&root, "/absent", Some(0o600), None, None)),
        Category::NotFound
    );
    Ok(())
}
