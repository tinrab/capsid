use std::{
    ffi::OsString,
    fs,
    io::Cursor,
    os::unix::{
        ffi::OsStringExt,
        fs::{PermissionsExt, symlink},
    },
    path::Path,
};

use capsid_core::len_u64;
use capsid_file::{Durability, Entry, Node, Result, Root, Snapshot, Tree};
use capsid_protocol::{read_frame, write_frame};

fn round_trip(snapshot: &Snapshot, scratch: &Path) -> Result<Snapshot> {
    let mut bytes = Vec::new();
    snapshot.send(&mut bytes)?;
    Snapshot::receive(&mut Cursor::new(bytes), scratch)
}

#[test]
fn test_directory_merge_preserves_binary_names_modes_links_and_unrelated_data() -> Result<()> {
    let input = tempfile::tempdir()?;
    let output = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    fs::create_dir_all(input.path().join("source/empty"))?;
    fs::create_dir_all(output.path().join("source"))?;
    let data = (0..=255).cycle().take(512 * 1024).collect::<Vec<u8>>();
    fs::write(input.path().join("source/file"), &data)?;
    fs::set_permissions(
        input.path().join("source/file"),
        fs::Permissions::from_mode(0o4751),
    )?;
    let raw = OsString::from_vec(b"non-utf8-\xff".to_vec());
    fs::write(input.path().join("source").join(&raw), b"opaque name")?;
    symlink("file", input.path().join("source/link"))?;
    symlink("/outside/never-read", input.path().join("source/absolute"))?;
    fs::write(output.path().join("source/keep"), b"unrelated")?;
    fs::write(output.path().join("sentinel"), b"old inode")?;
    fs::hard_link(
        output.path().join("sentinel"),
        output.path().join("source/file"),
    )?;
    let snapshot = Snapshot::capture(&Root::open(input.path())?, b"/source", scratch.path())?;
    let received = round_trip(&snapshot, scratch.path())?;
    assert_eq!(snapshot.tree().identity()?, received.tree().identity()?);
    let published =
        received.publish(&Root::open(output.path())?, b"/", None, Durability::Synced)?;
    assert_eq!(published.entries, 6);
    assert_eq!(fs::read(output.path().join("source/file"))?, data);
    assert_eq!(
        fs::metadata(output.path().join("source/file"))?
            .permissions()
            .mode()
            & 0o7777,
        0o751
    );
    assert_eq!(fs::read(output.path().join("source/keep"))?, b"unrelated");
    assert_eq!(fs::read(output.path().join("sentinel"))?, b"old inode");
    assert_eq!(
        fs::read(output.path().join("source").join(raw))?,
        b"opaque name"
    );
    assert_eq!(
        fs::read_link(output.path().join("source/link"))?,
        Path::new("file")
    );
    assert_eq!(
        fs::read_link(output.path().join("source/absolute"))?,
        Path::new("/outside/never-read")
    );
    assert!(output.path().join("source/empty").is_dir());
    // Repeating a completed copy converges without changing an unrelated inode.
    received.publish(&Root::open(output.path())?, b"/", None, Durability::Synced)?;
    assert_eq!(fs::read(output.path().join("sentinel"))?, b"old inode");
    Ok(())
}

#[test]
fn test_explicit_rooted_symlinks_work_but_received_parent_symlinks_cannot_escape() -> Result<()> {
    let input = tempfile::tempdir()?;
    let output = tempfile::tempdir()?;
    let outside = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    fs::create_dir_all(input.path().join("source/dir"))?;
    fs::write(input.path().join("source/dir/file"), b"new contents")?;
    symlink("/source/dir", input.path().join("alias"))?;
    let selected = Snapshot::capture(&Root::open(input.path())?, b"/alias/file", scratch.path())?;
    selected.publish(
        &Root::open(output.path())?,
        b"/chosen",
        None,
        Durability::Synced,
    )?;
    assert_eq!(fs::read(output.path().join("chosen"))?, b"new contents");

    fs::write(outside.path().join("file"), b"outside sentinel")?;
    fs::create_dir(output.path().join("source"))?;
    symlink(outside.path(), output.path().join("source/dir"))?;
    let tree = Snapshot::capture(&Root::open(input.path())?, b"/source", scratch.path())?;
    assert!(
        tree.publish(&Root::open(output.path())?, b"/", None, Durability::Synced)
            .is_err()
    );
    assert_eq!(fs::read(outside.path().join("file"))?, b"outside sentinel");
    assert_eq!(
        fs::read_link(output.path().join("source/dir"))?,
        outside.path()
    );
    symlink(
        outside.path().join("file"),
        output.path().join("selected-link"),
    )?;
    assert!(
        selected
            .publish(
                &Root::open(output.path())?,
                b"/selected-link",
                None,
                Durability::Synced
            )
            .is_err()
    );
    assert_eq!(fs::read(outside.path().join("file"))?, b"outside sentinel");
    Ok(())
}

#[test]
fn test_corrupt_or_truncated_streams_leave_no_received_payloads() -> Result<()> {
    let input = tempfile::tempdir()?;
    let sender_scratch = tempfile::tempdir()?;
    let receiver_scratch = tempfile::tempdir()?;
    fs::write(
        input.path().join("file"),
        b"a payload whose digest must match",
    )?;
    let snapshot = Snapshot::capture(&Root::open(input.path())?, b"file", sender_scratch.path())?;
    let mut bytes = Vec::new();
    snapshot.send(&mut bytes)?;
    assert!(
        Snapshot::receive(
            &mut Cursor::new(&bytes[..bytes.len() - 1]),
            receiver_scratch.path()
        )
        .is_err()
    );
    assert_eq!(fs::read_dir(receiver_scratch.path())?.count(), 0);
    let mut damaged = Vec::new();
    let mut cursor = Cursor::new(&bytes);
    while cursor.position() < len_u64(bytes.len()) {
        let mut packet: serde_json::Value = read_frame(&mut cursor)?;
        if packet["kind"] == "data"
            && let Some(encoded) = packet["bytes"].as_str()
        {
            let replacement = if encoded.starts_with('A') { "B" } else { "A" };
            packet["bytes"] = serde_json::json!(format!("{replacement}{}", &encoded[1..]));
        }
        write_frame(&mut damaged, &packet)?;
    }
    assert!(Snapshot::receive(&mut Cursor::new(damaged), receiver_scratch.path()).is_err());
    assert_eq!(fs::read_dir(receiver_scratch.path())?.count(), 0);
    Ok(())
}

#[test]
fn test_malicious_metadata_rejects_traversal_and_symlink_children() {
    let root = Entry {
        path: Vec::new(),
        node: Node::Directory { mode: 0o755 },
    };
    let tree = |entries| Tree {
        name: b"source".to_vec(),
        contents: false,
        entries,
    };
    for path in [b"/absolute".as_slice(), b"../escape", b"x/../escape"] {
        assert!(
            tree(vec![
                root.clone(),
                Entry {
                    path: path.to_vec(),
                    node: Node::Directory { mode: 0o755 }
                }
            ])
            .validate()
            .is_err()
        );
    }
    assert!(
        tree(vec![
            root.clone(),
            Entry {
                path: b"link".to_vec(),
                node: Node::Symlink {
                    target: b"/outside".to_vec()
                }
            },
            Entry {
                path: b"link/child".to_vec(),
                node: Node::Directory { mode: 0o755 }
            }
        ])
        .validate()
        .is_err()
    );
}
