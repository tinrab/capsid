use std::{
    ffi::OsString,
    fs,
    io::{self, Cursor},
    os::unix::{
        ffi::OsStringExt,
        fs::{PermissionsExt, symlink},
    },
};

use capsid_core::len_u64;
use capsid_file::{Durability, Entry, Node, Result, Root, Snapshot, Tree};
use capsid_protocol::{
    ContentDigest, VERSION,
    copy::{MAX_BYTES, MAX_ENTRIES},
    read_frame, write_frame,
};

fn round_trip(snapshot: &Snapshot, scratch: &std::path::Path) -> Result<Snapshot> {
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
        std::path::Path::new("file")
    );
    assert_eq!(
        fs::read_link(output.path().join("source/absolute"))?,
        std::path::Path::new("/outside/never-read")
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
fn test_directory_conflicts_are_preflighted_before_replacing_an_earlier_file() -> Result<()> {
    let input = tempfile::tempdir()?;
    let output = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    fs::create_dir_all(input.path().join("source/z-directory"))?;
    fs::create_dir(output.path().join("source"))?;
    fs::write(input.path().join("source/a-file"), b"replacement")?;
    fs::write(output.path().join("source/a-file"), b"original")?;
    fs::write(output.path().join("source/z-directory"), b"conflict")?;
    let snapshot = Snapshot::capture(&Root::open(input.path())?, b"source", scratch.path())?;
    assert!(
        snapshot
            .publish(&Root::open(output.path())?, b"/", None, Durability::Synced)
            .is_err()
    );
    assert_eq!(fs::read(output.path().join("source/a-file"))?, b"original");
    assert_eq!(
        fs::read(output.path().join("source/z-directory"))?,
        b"conflict"
    );
    Ok(())
}

#[test]
fn test_directory_contents_and_explicit_leaf_replacement_have_distinct_semantics() -> Result<()> {
    let input = tempfile::tempdir()?;
    let output = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    fs::create_dir(input.path().join("source"))?;
    fs::write(input.path().join("source/file"), b"payload")?;
    let contents = Snapshot::capture(&Root::open(input.path())?, b"/source/.", scratch.path())?;
    contents.publish(
        &Root::open(output.path())?,
        b"/",
        None,
        Durability::Unsynced,
    )?;
    assert_eq!(fs::read(output.path().join("file"))?, b"payload");
    assert!(!output.path().join("source").exists());
    let file = Snapshot::capture(&Root::open(input.path())?, b"/source/file", scratch.path())?;
    file.publish(
        &Root::open(output.path())?,
        b"/renamed",
        None,
        Durability::Synced,
    )?;
    assert_eq!(fs::read(output.path().join("renamed"))?, b"payload");
    Ok(())
}

#[test]
fn test_directory_contents_have_one_identity_whatever_the_directory_is_named() -> Result<()> {
    let input = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    for name in ["first", "second"] {
        fs::create_dir(input.path().join(name))?;
        fs::write(input.path().join(name).join("file"), b"payload")?;
    }
    let root = Root::open(input.path())?;
    let identity = |path: &[u8]| {
        Snapshot::capture(&root, path, scratch.path())?
            .tree()
            .identity()
    };
    assert_eq!(identity(b"/first/.")?, identity(b"/second/.")?);
    assert_ne!(identity(b"/first")?, identity(b"/second")?);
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
fn test_malicious_metadata_rejects_traversal_duplicates_links_modes_and_budgets() -> Result<()> {
    let root = Entry {
        path: Vec::new(),
        node: Node::Directory { mode: 0o755 },
    };
    let tree = |entries| Tree {
        name: b"source".to_vec(),
        contents: false,
        entries,
    };
    for path in [
        b"/absolute".as_slice(),
        b"../escape",
        b"x/../escape",
        b"./entry",
        b"x//entry",
        b"x\0y",
    ] {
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
    assert!(tree(vec![root.clone(), root.clone()]).validate().is_err());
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
    assert!(
        tree(vec![Entry {
            path: Vec::new(),
            node: Node::File {
                mode: 0o4755,
                bytes: 0,
                digest: ContentDigest::of(b"")
            }
        }])
        .validate()
        .is_err()
    );
    assert!(
        tree(vec![Entry {
            path: Vec::new(),
            node: Node::File {
                mode: 0o644,
                bytes: MAX_BYTES + 1,
                digest: ContentDigest::of(b"")
            }
        }])
        .validate()
        .is_err()
    );
    let scratch = tempfile::tempdir()?;
    let mut bytes = Vec::new();
    write_frame(
        &mut bytes,
        &serde_json::json!({"kind":"header", "version":VERSION, "name":[120], "contents":false, "count":MAX_ENTRIES+1, "identity":ContentDigest::of(b"")}),
    )?;
    assert!(Snapshot::receive(&mut Cursor::new(bytes), scratch.path()).is_err());
    assert_eq!(fs::read_dir(scratch.path())?.count(), 0);
    Ok(())
}

#[test]
fn test_fifo_is_neither_read_nor_replaced_by_copy() -> Result<()> {
    let source = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    rustix::fs::mknodat(
        rustix::fs::CWD,
        source.path().join("fifo"),
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )?;
    assert!(Snapshot::capture(&Root::open(source.path())?, b"fifo", scratch.path()).is_err());
    assert_eq!(fs::read_dir(scratch.path())?.count(), 0);
    fs::write(source.path().join("input"), b"ordinary contents")?;
    let snapshot = Snapshot::capture(&Root::open(source.path())?, b"input", scratch.path())?;
    assert!(
        snapshot
            .publish(
                &Root::open(source.path())?,
                b"fifo",
                None,
                Durability::Synced
            )
            .is_err()
    );
    let stat = rustix::fs::statat(
        rustix::fs::CWD,
        source.path().join("fifo"),
        rustix::fs::AtFlags::SYMLINK_NOFOLLOW,
    )?;
    assert_eq!(
        rustix::fs::FileType::from_raw_mode(stat.st_mode),
        rustix::fs::FileType::Fifo
    );
    Ok(())
}

#[test]
fn test_an_explicit_destination_mount_is_a_valid_copy_root() -> Result<()> {
    let input = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    let target = tempfile::Builder::new()
        .prefix("capsid-copy-mount-")
        .tempfile_in("/dev/shm")?;
    let name = target
        .path()
        .file_name()
        .ok_or_else(|| io::Error::other("missing test target basename"))?;
    fs::write(input.path().join(name), b"mounted destination")?;
    let snapshot = Snapshot::capture(
        &Root::open(input.path())?,
        name.as_encoded_bytes(),
        scratch.path(),
    )?;
    snapshot.publish(
        &Root::open(std::path::Path::new("/dev"))?,
        b"/shm",
        None,
        Durability::Synced,
    )?;
    assert_eq!(fs::read(target.path())?, b"mounted destination");
    Ok(())
}

#[test]
fn test_a_large_directory_tree_fits_a_small_descriptor_budget() -> Result<()> {
    const CHILD: &str = "CAPSID_COPY_DESCRIPTOR_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "test_a_large_directory_tree_fits_a_small_descriptor_budget",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()?;
        assert!(
            output.status.success(),
            "copy exceeded its descriptor budget: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return Ok(());
    }
    rustix::process::setrlimit(
        rustix::process::Resource::Nofile,
        rustix::process::Rlimit {
            current: Some(128),
            maximum: Some(128),
        },
    )?;
    let input = tempfile::tempdir()?;
    let output = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    fs::create_dir(input.path().join("source"))?;
    for index in 0..1500 {
        fs::create_dir(input.path().join(format!("source/directory-{index}")))?;
    }
    let snapshot = Snapshot::capture(&Root::open(input.path())?, b"source", scratch.path())?;
    snapshot.publish(&Root::open(output.path())?, b"/", None, Durability::Synced)?;
    assert_eq!(fs::read_dir(output.path().join("source"))?.count(), 1500);
    Ok(())
}

#[test]
fn test_maximum_depth_fits_a_connection_worker_stack() -> Result<()> {
    const CHILD: &str = "CAPSID_COPY_STACK_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "test_maximum_depth_fits_a_connection_worker_stack",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()?;
        assert!(
            output.status.success(),
            "copy exceeded its worker stack budget: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return Ok(());
    }
    let input = tempfile::tempdir()?;
    let output = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    let mut deepest = input.path().join("source");
    for _ in 0..capsid_file::MAX_DEPTH {
        fs::create_dir(&deepest)?;
        deepest.push("d");
    }
    fs::write(&deepest, b"deepest payload")?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut workers = capsid_relay::Connections::default();
    let copy = move || -> Result<()> {
        let snapshot = Snapshot::capture(&Root::open(input.path())?, b"source", scratch.path())?;
        let received = round_trip(&snapshot, scratch.path())?;
        received.publish(&Root::open(output.path())?, b"/", None, Durability::Synced)?;
        sender
            .send(fs::read(
                output.path().join(
                    deepest
                        .strip_prefix(input.path())
                        .map_err(io::Error::other)?,
                ),
            )?)
            .map_err(io::Error::other)?;
        Ok(())
    };
    assert!(workers.spawn(move |_| copy().map_err(io::Error::other))?);
    assert_eq!(
        receiver.recv().map_err(io::Error::other)?,
        b"deepest payload"
    );
    Ok(())
}

#[test]
fn test_queued_siblings_share_the_full_tree_budget_without_reducing_capacity() -> Result<()> {
    let input = tempfile::tempdir()?;
    let scratch = tempfile::tempdir()?;
    let mut directory = input.path().join("source");
    fs::create_dir(&directory)?;
    for level in 0..16 {
        for index in 0..if level == 15 { 254 } else { 255 } {
            fs::create_dir(directory.join(format!("z-{index:03}")))?;
        }
        directory.push("a");
        fs::create_dir(&directory)?;
    }
    let snapshot = Snapshot::capture(&Root::open(input.path())?, b"source", scratch.path())?;
    assert_eq!(snapshot.tree().entries.len(), MAX_ENTRIES);
    fs::create_dir(directory.join("one-too-many"))?;
    let error = Snapshot::capture(&Root::open(input.path())?, b"source", scratch.path())
        .err()
        .ok_or_else(|| io::Error::other("oversized source was accepted"))?;
    assert!(error.to_string().contains("entry limit"));
    assert_eq!(fs::read_dir(scratch.path())?.count(), 1);
    Ok(())
}
