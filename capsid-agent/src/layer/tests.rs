use std::os::unix::fs::symlink;

use tar::Archive;

use super::*;

fn tree() -> Result<tempfile::TempDir> {
    let root = tempfile::tempdir()?;
    fs::create_dir_all(root.path().join("a").join("x".repeat(120)))?;
    fs::write(root.path().join("a/b.txt"), b"hello")?;
    fs::hard_link(root.path().join("a/b.txt"), root.path().join("c"))?;
    symlink("a/b.txt", root.path().join("link"))?;
    fs::create_dir_all(root.path().join("etc"))?;
    fs::write(
        root.path().join("etc/resolv.conf"),
        b"nameserver 192.0.2.1\n",
    )?;
    fs::create_dir_all(root.path().join("run/capsid"))?;
    Ok(root)
}

// An entry's path, type, link target, and data.
type Listed = (String, EntryType, Option<String>, Vec<u8>);

fn entries(bytes: &[u8]) -> Result<Vec<Listed>> {
    let mut found = Vec::new();
    for entry in Archive::new(bytes).entries()? {
        let mut entry = entry?;
        let path = entry.path()?.display().to_string();
        let kind = entry.header().entry_type();
        let link = entry.link_name()?.map(|link| link.display().to_string());
        let mut data = Vec::new();
        entry.read_to_end(&mut data)?;
        found.push((path, kind, link, data));
    }
    Ok(found)
}

#[test]
fn test_a_tree_writes_the_same_sorted_layer_twice() -> Result<()> {
    let root = tree()?;
    let mut first = Vec::new();
    let count = write(root.path(), &mut first, u64::MAX)?;
    let mut second = Vec::new();
    write(root.path(), &mut second, u64::MAX)?;
    assert_eq!(first, second);
    assert_eq!(first.len() % 512, 0);

    let found = entries(&first)?;
    assert_eq!(found.len(), count);
    let long = format!("a/{}/", "x".repeat(120));
    let summary: Vec<_> = found
        .iter()
        .map(|(path, kind, link, _)| (path.as_str(), *kind, link.as_deref()))
        .collect();
    assert_eq!(
        summary,
        [
            ("a/", EntryType::Directory, None),
            ("a/b.txt", EntryType::Regular, None),
            (long.as_str(), EntryType::Directory, None),
            ("c", EntryType::Link, Some("a/b.txt")),
            ("etc/", EntryType::Directory, None),
            ("link", EntryType::Symlink, Some("a/b.txt")),
            ("run/", EntryType::Directory, None),
        ]
    );
    assert_eq!(found[1].3, b"hello");
    Ok(())
}

#[test]
fn test_a_layer_over_its_limit_fails() -> Result<()> {
    let root = tree()?;
    assert!(write(root.path(), io::sink(), 1024).is_err());
    Ok(())
}

#[test]
fn test_pax_records_count_their_own_length() {
    assert_eq!(pax_record(b"path", b"x"), b"9 path=x\n");
    let long = pax_record(b"path", &[b'y'; 95]);
    assert_eq!(long.len(), 105);
    assert!(long.starts_with(b"105 path="));
}
