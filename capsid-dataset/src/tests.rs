use std::{
    collections::BTreeSet,
    fs::{self, Permissions},
    io,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::Path,
    process::Command,
    sync::Mutex,
    time::{Duration, SystemTime},
};

use capsid_core::{Category, sync, testing::Result};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DatasetId, InstanceId, ProjectId,
    dataset::{Entry, Manifest, Missing},
};
use capsid_protocol::ContentDigest;
use tar::EntryType;

use super::*;
use crate::{archive::read_tree, files::adopt};

// Small pieces, so that a file takes several.
const PIECE: usize = 4;

fn root(directory: &Path, name: &str) -> StateRoot {
    StateRoot::new(directory.join(name))
}

// A model as Hugging Face keeps it, with links to its content.
fn model(directory: &Path, content: &str) -> Result<Scanned> {
    let model = directory.join("model");
    if model.exists() {
        fs::remove_dir_all(&model)?;
    }

    fs::create_dir_all(model.join("blobs"))?;
    fs::write(model.join("blobs/weights"), content)?;
    fs::write(model.join("blobs/copy"), content)?;
    fs::write(model.join("run.sh"), "#!/bin/sh")?;
    fs::set_permissions(model.join("run.sh"), Permissions::from_mode(0o755))?;
    symlink("blobs/weights", model.join("model.safetensors"))?;
    Ok(scan(&model, u64::MAX)?)
}

async fn copy(
    from: &StateRoot,
    to: &StateRoot,
    key: &Key,
    fail_after: usize,
) -> Result<usize, Error> {
    let sent = Mutex::new(0);
    fetch(to, key, |digest, offset| {
        let piece = match &digest {
            None => read(from, key, None, offset, PIECE),
            Some(digest) => {
                let mut sent = sync::lock(&sent);
                *sent += 1;
                if *sent > fail_after {
                    Err(Error::busy("the connection broke"))
                } else {
                    read(from, key, Some(digest), offset, PIECE)
                }
            }
        };
        async move { piece }
    })
    .await?;
    let sent = *sync::lock(&sent);
    Ok(sent)
}

#[test]
fn test_a_version_is_laid_out_once_with_its_links_and_modes() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let scanned = model(directory.path(), "weights of a model")?;
    let key = adopt(&root, ProjectId::DEFAULT, &scanned)?;
    let tree = check_out(&root, &key)?;
    assert_eq!(check_out(&root, &key)?, tree);
    assert_eq!(
        fs::read_to_string(tree.join("model.safetensors"))?,
        "weights of a model"
    );
    // Both names are links to one stored file.
    let weights = fs::metadata(tree.join("blobs/weights"))?;
    assert_eq!(weights.ino(), fs::metadata(tree.join("blobs/copy"))?.ino());
    assert_eq!(weights.mode() & 0o777, 0o444);
    assert_eq!(fs::metadata(tree.join("run.sh"))?.mode() & 0o777, 0o555);
    // What was scanned can change without changing the version.
    fs::write(directory.path().join("model/blobs/weights"), "changed")?;
    assert_eq!(
        fs::read_to_string(tree.join("blobs/weights"))?,
        "weights of a model"
    );
    assert_eq!(scan(&tree, u64::MAX)?.manifest, scanned.manifest);
    Ok(())
}

#[test]
fn test_links_that_lead_outside_are_refused() -> Result {
    let directory = tempfile::tempdir()?;
    fs::write(directory.path().join("secret"), "secret")?;
    let data = directory.path().join("data");
    fs::create_dir(&data)?;
    symlink("../secret", data.join("link"))?;
    assert!(scan(&data, u64::MAX).is_err());
    fs::remove_file(data.join("link"))?;
    symlink(directory.path().join("secret"), data.join("link"))?;
    assert!(scan(&data, u64::MAX).is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_an_interrupted_copy_goes_on_where_it_stopped() -> Result {
    let directory = tempfile::tempdir()?;
    let (from, to) = (root(directory.path(), "a"), root(directory.path(), "b"));
    let scanned = model(directory.path(), "twenty bytes of data")?;
    let key = adopt(&from, ProjectId::DEFAULT, &scanned)?;
    assert!(copy(&from, &to, &key, 3).await.is_err());
    assert!(!holds(&to, &key));
    let rest = copy(&from, &to, &key, usize::MAX).await?;
    // 20 and 9 bytes take 8 pieces of 4, of which 3 are here.
    assert_eq!(rest, 5);
    assert!(holds(&to, &key));
    check_out(&to, &key)?;
    Ok(())
}

#[test]
fn test_a_file_with_other_content_is_dropped() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let mut file = Missing {
        digest: ContentDigest::of(b"right"),
        bytes: 5,
        offset: 0,
    };
    let project = ProjectId::DEFAULT;
    assert_eq!(receive(&root, project, &file, b"wr", None)?, 2);
    // A sender that lost count learns what is here.
    assert_eq!(receive(&root, project, &file, b"wr", None)?, 2);
    file.offset = 2;
    assert!(receive(&root, project, &file, b"ong, and longer", None).is_err());
    assert!(receive(&root, project, &file, b"ong", None).is_err());
    file.offset = 0;
    assert_eq!(receive(&root, project, &file, b"right", None)?, 5);
    let manifest = Manifest {
        entries: [(
            "right".to_owned(),
            Entry::File {
                digest: file.digest.clone(),
                bytes: 5,
                executable: false,
            },
        )]
        .into(),
    };
    let key = store_manifest(&root, project, &manifest)?;
    let piece = read(&root, &key, Some(&file.digest), 1, 3)?;
    assert_eq!(piece, b"igh");
    // A version reads only the files it lists.
    let unlisted = read(&root, &key, Some(&ContentDigest::of(b"other")), 0, 3);
    assert_eq!(
        unlisted.err().map(|error| error.category()),
        Some(Category::NotFound)
    );
    // Another project does not see it.
    let other = Key {
        project: ProjectId::new(),
        manifest: key.manifest.clone(),
    };
    let unseen = read(&root, &other, Some(&file.digest), 0, 3);
    assert_eq!(
        unseen.err().map(|error| error.category()),
        Some(Category::Busy)
    );
    Ok(())
}

#[test]
fn test_room_comes_from_the_version_unused_the_longest() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let mut keys = Vec::new();
    for (age, content) in [(30, "a"), (20, "b"), (10, "c")] {
        let content = content.repeat(64 * 1024);
        let key = adopt(
            &root,
            ProjectId::DEFAULT,
            &model(directory.path(), &content)?,
        )?;
        let tree = check_out(&root, &key)?;
        let used = SystemTime::now() - Duration::from_secs(age);
        fs::File::open(tree)?.set_modified(used)?;
        keys.push(key);
    }

    let used = BTreeSet::from([keys[0].clone()]);
    limit(&root, Some(200 * 1024))?;
    make_room(&root, &used, 64 * 1024)?;
    let held: Vec<bool> = keys.iter().map(|key| holds(&root, key)).collect();
    assert_eq!(held, [true, false, true]);
    check_out(&root, &keys[2])?;
    limit(&root, Some(100 * 1024))?;
    assert!(make_room(&root, &used, 64 * 1024).is_err());
    assert!(holds(&root, &keys[0]));
    Ok(())
}

#[test]
fn test_making_room_leaves_what_another_transfer_wrote() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let old = adopt(
        &root,
        ProjectId::DEFAULT,
        &model(directory.path(), &"a".repeat(64 * 1024))?,
    )?;
    let content = b"in two pieces";
    let mut file = Missing {
        digest: ContentDigest::of(content),
        bytes: u64::try_from(content.len())?,
        offset: 0,
    };
    let (first, rest) = content.split_at(PIECE);
    file.offset = receive(&root, ProjectId::DEFAULT, &file, first, None)?;
    limit(&root, Some(64 * 1024))?;
    make_room(&root, &BTreeSet::new(), 32 * 1024)?;
    assert!(!holds(&root, &old));
    assert_eq!(
        receive(&root, ProjectId::DEFAULT, &file, rest, None)?,
        file.bytes
    );
    Ok(())
}

#[test]
fn test_a_sweep_keeps_recorded_versions_and_recent_uploads() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let key = adopt(
        &root,
        ProjectId::DEFAULT,
        &model(directory.path(), "weights")?,
    )?;
    sweep(&root, &BTreeSet::new())?;
    assert!(holds(&root, &key));
    sweep(&root, &BTreeSet::from([key.clone()]))?;
    check_out(&root, &key)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_what_a_sandbox_wrote_reaches_a_controller() -> Result {
    let directory = tempfile::tempdir()?;
    let (worker, controller) = (root(directory.path(), "w"), root(directory.path(), "c"));
    fs::create_dir(&*worker)?;
    model(directory.path(), "trained weights")?;
    let (instance, attempt) = (InstanceId::new(), AttemptId::new());
    let written = directory.path().join("model");
    let project = ProjectId::DEFAULT;
    let writer = Writer {
        instance,
        attempt,
        dataset: DatasetId::new(),
        project,
    };
    collect(&worker, &written, &writer, u64::MAX)?;
    settle(&worker, attempt, true)?;
    let output = outputs(&worker)?.pop().ok_or("no output")?;
    assert!(output.wanted);
    upload(&worker, &output.key, PIECE, |file, data| {
        let received = receive(&controller, project, &file, &data, None);
        async move { received }
    })
    .await?;
    assert!(!holds(&controller, &output.key));
    complete(&controller, &output.key)?;
    check_out(&controller, &output.key)?;
    discard(&worker, &output)?;
    assert_eq!(outputs(&worker)?.len(), 0);

    collect(&worker, &written, &writer, u64::MAX)?;
    settle(&worker, attempt, false)?;
    assert_eq!(outputs(&worker)?.len(), 0);
    Ok(())
}

#[test]
fn test_a_version_costs_what_its_files_have() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let mut scanned = model(directory.path(), "weights")?;
    let project = ProjectId::DEFAULT;
    adopt(&root, project, &scanned)?;
    for entry in scanned.manifest.entries.values_mut() {
        if let Entry::File { bytes, .. } = entry {
            *bytes = 0;
        }
    }
    assert!(store_manifest(&root, project, &scanned.manifest).is_err());
    Ok(())
}

#[test]
fn test_files_that_no_version_names_have_a_bound() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let content = vec![7; 64 * 1024];
    let file = |content: &[u8]| Missing {
        digest: ContentDigest::of(content),
        bytes: 64 * 1024,
        offset: 0,
    };
    let most = Some(100 * 1024);
    let project = ProjectId::DEFAULT;
    receive(&root, project, &file(&content), &content, most)?;
    let other = vec![8; 64 * 1024];
    assert!(receive(&root, project, &file(&other), &other, most).is_err());
    Ok(())
}

#[test]
fn test_a_file_with_holes_is_refused_before_it_is_read() -> Result {
    let directory = tempfile::tempdir()?;
    let data = directory.path().join("data");
    fs::create_dir(&data)?;
    fs::File::create(data.join("holes"))?.set_len(1 << 40)?;
    assert!(scan(&data, 1 << 20).is_err());
    Ok(())
}

#[test]
fn test_one_copy_serves_every_name_of_a_program() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let data = directory.path().join("data");
    fs::create_dir(&data)?;
    for name in ["a", "b"] {
        fs::write(data.join(name), "program")?;
        fs::set_permissions(data.join(name), Permissions::from_mode(0o755))?;
    }
    let key = adopt(&root, ProjectId::DEFAULT, &scan(&data, u64::MAX)?)?;
    let tree = check_out(&root, &key)?;
    let inode = |name| Ok::<_, io::Error>(fs::metadata(tree.join(name))?.ino());
    assert_eq!(inode("a")?, inode("b")?);
    assert_eq!(
        fs::metadata(tree.join("a"))?.permissions().mode() & 0o777,
        0o555
    );
    Ok(())
}

fn archive(entries: &[(&str, EntryType, &str)]) -> Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, kind, content) in entries {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(*kind);
        let script = Path::new(name)
            .extension()
            .is_some_and(|extension| extension == "sh");
        header.set_mode(if script { 0o755 } else { 0o644 });
        match kind {
            EntryType::Symlink | EntryType::Link => {
                header.set_size(0);
                builder.append_link(&mut header, name, content)?;
            }
            _ => {
                header.set_size(content.len() as u64);
                builder.append_data(&mut header, name, content.as_bytes())?;
            }
        }
    }
    Ok(builder.into_inner()?)
}

#[test]
fn test_a_tree_from_a_guest_becomes_a_version() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let tar = archive(&[
        ("renders", EntryType::Directory, ""),
        ("renders/a.png", EntryType::Regular, "pixels"),
        ("renders/run.sh", EntryType::Regular, "#!/bin/sh"),
        ("latest.png", EntryType::Symlink, "renders/a.png"),
    ])?;
    let key = read_tree(&root, ProjectId::DEFAULT, tar.as_slice(), u64::MAX)?;
    let tree = check_out(&root, &key)?;
    assert_eq!(fs::read_to_string(tree.join("latest.png"))?, "pixels");
    assert_eq!(
        fs::metadata(tree.join("renders/run.sh"))?.mode() & 0o777,
        0o555
    );
    Ok(())
}

#[test]
fn test_a_tree_from_a_guest_may_hold_only_files_directories_and_inner_links() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    for entries in [
        vec![("escape", EntryType::Symlink, "../../etc/passwd")],
        vec![("fifo", EntryType::Fifo, "")],
        vec![
            ("a", EntryType::Regular, "one"),
            ("b", EntryType::Link, "a"),
        ],
        vec![("big", EntryType::Regular, "more than ten bytes")],
    ] {
        let tar = archive(&entries)?;
        assert!(read_tree(&root, ProjectId::DEFAULT, tar.as_slice(), 10).is_err());
    }
    Ok(())
}

#[test]
fn test_a_version_becomes_one_disk_owned_by_root() -> Result {
    let directory = tempfile::tempdir()?;
    let root = root(directory.path(), "host");
    let scanned = model(directory.path(), "weights of a model")?;
    let key = adopt(&root, ProjectId::DEFAULT, &scanned)?;
    let disk = disk(&root, &key)?;
    assert_eq!(super::disk(&root, &key)?, disk);
    assert_eq!(fs::metadata(&disk)?.mode() & 0o777, 0o444);
    let listing = Command::new("debugfs")
        .args(["-R", "stat /blobs/weights"])
        .arg(&disk)
        .output()?;
    let listing = String::from_utf8_lossy(&listing.stdout);
    assert!(listing.contains("User:     0"), "{listing}");
    assert!(listing.contains("Size: 18"), "{listing}");
    Ok(())
}
