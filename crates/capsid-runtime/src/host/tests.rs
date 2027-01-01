use std::{fs, os::unix::fs::symlink};

use capsid_core::testing::Result;

use super::{directory_in, file_in};

#[test]
fn test_mount_points_replace_links_and_files_left_in_the_root() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("root");
    let outside = temporary.path().join("outside");
    fs::create_dir_all(&root)?;
    fs::create_dir_all(&outside)?;
    symlink(&outside, root.join("proc"))?;
    fs::write(root.join("sys"), b"file")?;
    let proc = directory_in(&root, "proc")?;
    let channel = directory_in(&root, "/.capsid/channel")?;
    assert!(fs::symlink_metadata(&proc)?.is_dir());
    assert!(fs::symlink_metadata(root.join("sys")).is_ok());
    assert!(directory_in(&root, "sys")?.is_dir());
    assert_eq!(channel, root.join(".capsid/channel"));
    assert!(fs::read_dir(&outside)?.next().is_none());

    fs::create_dir_all(root.join(".capsid/agent"))?;
    let agent = file_in(&root, ".capsid/agent")?;
    assert!(fs::symlink_metadata(&agent)?.is_file());
    assert_eq!(file_in(&root, ".capsid/agent")?, agent);
    Ok(())
}
