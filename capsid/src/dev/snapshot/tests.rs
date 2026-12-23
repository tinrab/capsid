use std::{os::unix::fs::symlink, thread, time::Duration};

use capsid_core::testing::Result;

use super::*;

fn names(tree: &Tree) -> Vec<&str> {
    tree.manifest.entries.keys().map(String::as_str).collect()
}

#[test]
fn test_the_walk_skips_git_ignored_and_excluded_paths() -> Result {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    fs::create_dir_all(root.join(".git/objects"))?;
    fs::create_dir_all(root.join("src"))?;
    fs::create_dir_all(root.join("target/debug"))?;
    fs::create_dir_all(root.join("renders"))?;
    fs::write(root.join(".git/HEAD"), "ref")?;
    fs::write(root.join(".gitignore"), "target/\n*.log\n")?;
    fs::write(root.join("src/main.rs"), "fn main() {}")?;
    fs::write(root.join("target/debug/app"), "binary")?;
    fs::write(root.join("build.log"), "log")?;
    fs::write(root.join("renders/a.png"), "png")?;
    fs::write(root.join("scene.blend1"), "backup")?;
    fs::write(root.join(".env.example"), "A=1")?;

    let tree = walk(root, &["renders/".to_owned(), "*.blend1".to_owned()], None)?;
    assert_eq!(
        names(&tree),
        [".env.example", ".gitignore", "src", "src/main.rs"]
    );
    Ok(())
}

#[test]
fn test_links_stay_links_and_executables_keep_their_bit() -> Result {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    fs::create_dir_all(root.join("bin"))?;
    fs::write(root.join("bin/run.sh"), "#!/bin/sh")?;
    fs::set_permissions(root.join("bin/run.sh"), fs::Permissions::from_mode(0o755))?;
    fs::write(root.join("README"), "read me")?;
    symlink("bin/run.sh", root.join("run"))?;
    symlink("/etc/passwd", root.join("outside"))?;
    symlink("missing", root.join("dangling"))?;

    let tree = walk(root, &[], None)?;
    assert_eq!(names(&tree), ["README", "bin", "bin/run.sh", "run"]);
    assert!(matches!(
        tree.manifest.entries["bin/run.sh"],
        Entry::File {
            executable: true,
            ..
        }
    ));
    assert!(matches!(
        tree.manifest.entries["README"],
        Entry::File {
            executable: false,
            ..
        }
    ));
    assert_eq!(
        tree.manifest.entries["run"],
        Entry::Link {
            target: "bin/run.sh".to_owned()
        }
    );
    Ok(())
}

#[test]
fn test_the_index_notices_an_edit_behind_an_old_modification_time() -> Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("a");
    fs::write(&path, "one")?;
    let before = fs::metadata(&path)?;
    let stamp = Stamp::of(&before);
    let known = || Seen {
        stamp: Stamp::of(&before),
        digest: ContentDigest::of(b"known"),
    };
    assert_eq!(
        digest(&path, &stamp, Some(known()))?,
        Some(ContentDigest::of(b"known"))
    );

    // Past a tick of the file system's clock.
    thread::sleep(Duration::from_millis(20));
    fs::write(&path, "two")?;
    File::options()
        .write(true)
        .open(&path)?
        .set_modified(before.modified()?)?;
    let stamp = Stamp::of(&fs::metadata(&path)?);
    assert_eq!(
        digest(&path, &stamp, Some(known()))?,
        Some(ContentDigest::of(b"two"))
    );
    assert_eq!(digest(&directory.path().join("gone"), &stamp, None)?, None);
    Ok(())
}

#[test]
fn test_the_index_keeps_no_file_that_just_changed() -> Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("a");
    fs::write(&path, "one")?;
    let stamp = Stamp::of(&fs::metadata(&path)?);
    let now = UnixMillis::now();
    assert!(!stamp.settled(now));
    assert!(stamp.settled(now + Duration::from_secs(2)));
    Ok(())
}

#[test]
fn test_an_ignore_file_brings_back_what_gitignore_leaves_out() -> Result {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    fs::create_dir_all(root.join("build"))?;
    fs::write(root.join("build/kept"), "kept")?;
    fs::write(root.join("a.log"), "log")?;
    fs::write(root.join("b.log"), "log")?;
    fs::write(root.join(".gitignore"), "build/\n*.log\n")?;
    fs::write(root.join(".ignore"), "!build/\n!a.log\n")?;
    let tree = walk(root, &[], None)?;
    assert_eq!(
        names(&tree),
        [".gitignore", ".ignore", "a.log", "build", "build/kept"]
    );
    Ok(())
}

#[test]
fn test_a_tree_over_the_limit_names_its_largest_directories() -> Result {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    fs::create_dir_all(root.join("node_modules/left-pad"))?;
    for index in 0..=MAX_ENTRIES {
        fs::write(root.join(format!("node_modules/left-pad/{index}")), "")?;
    }

    let error = walk(root, &[], None).err().ok_or("the walk passed")?;
    assert!(
        error.to_string().contains("node_modules/left-pad/"),
        "{error}"
    );
    Ok(())
}
