use std::process::Command;

use capsid_core::{len_u64, testing::Result};

use super::*;

fn file(contents: &[u8]) -> Entry {
    Entry::File {
        digest: ContentDigest::of(contents),
        bytes: len_u64(contents.len()),
        executable: false,
    }
}

fn manifest(entries: &[(&str, Entry)]) -> Manifest {
    Manifest {
        entries: entries
            .iter()
            .map(|(path, entry)| ((*path).to_owned(), entry.clone()))
            .collect(),
    }
}

// Runs a script of a push on a directory of this machine.
fn run(root: &Path, script: &str, paths: &[&str]) -> Result {
    let paths: Vec<String> = paths.iter().map(|path| (*path).to_owned()).collect();
    let argv = script_argv(
        root.to_str().ok_or("the path is not UTF-8")?,
        script,
        &paths,
    );
    let output = Command::new(&argv[0]).args(&argv[1..]).output()?;
    assert!(output.status.success(), "{output:?}");
    Ok(())
}

fn git_output(root: &Path, arguments: &str) -> Result<String> {
    let git = git(root.to_str().ok_or("the path is not UTF-8")?);
    let output = Command::new("/bin/sh")
        .args(["-ec", &format!("{git} {arguments}")])
        .output()?;
    assert!(output.status.success(), "{output:?}");
    Ok(String::from_utf8(output.stdout)?)
}

#[test]
fn test_a_push_writes_what_changed_and_removes_what_went() {
    let old = manifest(&[
        ("src", Entry::Directory),
        ("src/a.rs", file(b"a")),
        ("src/b.rs", file(b"b")),
        ("old", Entry::Directory),
        ("old-er", file(b"o")),
        ("old/in", Entry::Directory),
        ("old/in/x", file(b"x")),
        ("swap", file(b"file")),
        ("tree", Entry::Directory),
        ("tree/leaf", file(b"leaf")),
    ]);
    let new = manifest(&[
        ("src", Entry::Directory),
        ("src/a.rs", file(b"a")),
        ("src/b.rs", file(b"b2")),
        ("src/c.rs", file(b"c")),
        ("swap", Entry::Directory),
        ("swap/inner", file(b"i")),
        ("tree", file(b"tree")),
    ]);
    let difference = difference(&[old], &new);
    assert_eq!(
        difference.files,
        ["old-er", "old/in/x", "swap", "tree/leaf"]
    );
    assert_eq!(difference.directories, ["old/in", "old"]);
    assert_eq!(difference.replaced, ["tree"]);
    assert_eq!(
        difference.written,
        ["src/b.rs", "src/c.rs", "swap", "swap/inner", "tree"]
    );
}

#[test]
fn test_a_push_repairs_what_interrupted_ones_left() {
    let finished = manifest(&[("a", file(b"1")), ("same", file(b"s"))]);
    let second = manifest(&[
        ("a", file(b"2")),
        ("added", file(b"new")),
        ("same", file(b"s")),
    ]);
    let third = manifest(&[
        ("a", file(b"1")),
        ("other", file(b"new")),
        ("same", file(b"s")),
    ]);
    let new = finished.clone();
    let difference = difference(&[finished, second, third], &new);
    assert_eq!(difference.files, ["added", "other"]);
    assert_eq!(difference.written, ["a"]);
}

#[test]
fn test_removal_leaves_what_only_the_box_has() -> Result {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    fs::create_dir_all(root.join("web/node_modules"))?;
    fs::create_dir_all(root.join("empty"))?;
    fs::create_dir_all(root.join("turned"))?;
    fs::create_dir_all(root.join("replaced/cache"))?;
    fs::write(root.join("web/a"), "")?;
    fs::write(root.join("-n"), "")?;
    symlink("web", root.join("link"))?;
    run(
        root,
        REMOVE_FILES,
        &["web/a", "-n", "link", "turned", "gone", "web/a/b"],
    )?;
    run(root, REMOVE_DIRECTORIES, &["web", "empty", "gone"])?;
    run(root, REMOVE_REPLACED, &["replaced"])?;
    let mut left: Vec<_> = fs::read_dir(root)?
        .map(|entry| Ok(entry?.file_name()))
        .collect::<Result<_>>()?;
    left.sort();
    assert_eq!(left, ["turned", "web"]);
    assert!(root.join("web/node_modules").is_dir());
    Ok(())
}

#[test]
fn test_the_boxs_git_takes_exactly_what_was_pushed() -> Result {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    git_output(root, "init -q")?;
    fs::write(root.join(".gitignore"), "*.log\n")?;
    for name in ["[x].txt", "x.txt", ":colon", "-dash", "kept.log", "old"] {
        fs::write(root.join(name), name)?;
    }

    let path = root.to_str().ok_or("the path is not UTF-8")?;
    run(
        root,
        &add_paths(path),
        &["[x].txt", ":colon", "-dash", "kept.log", "old"],
    )?;
    assert_eq!(
        git_output(root, "ls-files")?,
        "-dash\n:colon\n[x].txt\nkept.log\nold\n"
    );

    fs::remove_file(root.join("old"))?;
    run(root, &forget_paths(path), &["old", "empty", "never"])?;
    assert_eq!(
        git_output(root, "ls-files")?,
        "-dash\n:colon\n[x].txt\nkept.log\n"
    );
    Ok(())
}

#[test]
fn test_a_staged_file_is_a_copy_of_what_the_snapshot_read() -> Result {
    let directory = tempfile::tempdir()?;
    let (source, target) = (directory.path().join("a"), directory.path().join("b"));
    fs::write(&source, "one")?;
    fs::set_permissions(&source, fs::Permissions::from_mode(0o600))?;
    stage_file(&source, &target, &ContentDigest::of(b"one"))?;
    fs::set_permissions(&target, fs::Permissions::from_mode(0o644))?;
    assert_eq!(fs::metadata(&source)?.permissions().mode() & 0o777, 0o600);

    fs::write(&source, "two")?;
    let error = stage_file(&source, &target, &ContentDigest::of(b"one"))
        .err()
        .ok_or("a changed file was staged")?;
    assert!(error.to_string().contains("changed while"), "{error}");
    Ok(())
}
