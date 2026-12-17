use super::*;

#[test]
fn test_paths_are_made_absolute_by_name() {
    assert_eq!(normalize("."), "/");
    assert_eq!(normalize(""), "/");
    assert_eq!(normalize("work/notes.txt"), "/work/notes.txt");
    assert_eq!(normalize("/work/./a/../b/"), "/work/b");
    assert_eq!(normalize("../../etc/hosts"), "/etc/hosts");
}

#[test]
fn test_a_posix_rename_carries_two_strings() {
    let mut data = Vec::new();
    for text in ["/from", "/to"] {
        data.extend_from_slice(&u32::try_from(text.len()).unwrap_or_default().to_be_bytes());
        data.extend_from_slice(text.as_bytes());
    }
    assert_eq!(
        two_strings(&data),
        Some(("/from".to_owned(), "/to".to_owned()))
    );
    assert_eq!(two_strings(&data[..7]), None);
    assert_eq!(two_strings(&[0, 0, 0, 9, b'x']), None);
}

#[test]
fn test_entries_carry_their_type_and_failures_their_status() {
    let entry = Entry {
        name: "work".to_owned(),
        lossy: false,
        kind: Kind::Directory,
        size: 4096,
        mode: 0o755,
        uid: 0,
        gid: 0,
        modified_ms: 1_700_000_000_999,
        target: None,
    };
    let attrs = attributes(&entry);
    assert_eq!(attrs.permissions, Some(0o040_755));
    assert!(attrs.is_dir());
    assert_eq!(attrs.mtime, Some(1_700_000_000));
    assert_eq!(code_of(Category::NotFound), StatusCode::NoSuchFile);
    assert_eq!(
        code_of(Category::PermissionDenied),
        StatusCode::PermissionDenied
    );
    assert_eq!(code_of(Category::Unsupported), StatusCode::OpUnsupported);
    assert_eq!(code_of(Category::Conflict), StatusCode::Failure);
}
