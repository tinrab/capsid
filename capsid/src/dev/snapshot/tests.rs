use std::os::unix::fs::symlink;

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
