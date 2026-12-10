use std::{
    fs::{self, File},
    io::{Seek, Write},
    os::unix::fs::PermissionsExt,
};

use capsid_core::{len_u64, testing::Result};
use tar::{Builder, EntryType, Header};

use super::{LayerFile, Owners, apply_layer, remove_root};
use crate::selection::LayerEncoding;

enum Item<'a> {
    Directory(&'a str, u32),
    File(&'a str, &'a [u8], u32),
    Symlink(&'a str, &'a str),
    Device(&'a str),
}

fn layer(items: &[Item<'_>]) -> Result<LayerFile> {
    let mut file = tempfile::tempfile()?;
    {
        let mut builder = Builder::new(&mut file);
        for item in items {
            let mut header = Header::new_ustar();
            match item {
                Item::Directory(path, mode) => {
                    header.set_entry_type(EntryType::Directory);
                    header.set_mode(*mode);
                    header.set_size(0);
                    builder.append_data(&mut header, path, &[][..])?;
                }
                Item::File(path, data, mode) => {
                    header.set_entry_type(EntryType::Regular);
                    header.set_mode(*mode);
                    header.set_size(len_u64(data.len()));
                    builder.append_data(&mut header, path, *data)?;
                }
                Item::Symlink(path, target) => {
                    header.set_entry_type(EntryType::Symlink);
                    header.set_size(0);
                    builder.append_link(&mut header, path, target)?;
                }
                Item::Device(path) => {
                    header.set_entry_type(EntryType::Char);
                    header.set_size(0);
                    builder.append_data(&mut header, path, &[][..])?;
                }
            }
        }
        builder.finish()?;
    }
    file.flush()?;
    file.rewind()?;
    Ok(LayerFile {
        file,
        encoding: LayerEncoding::Tar,
    })
}

#[test]
fn test_layers_apply_in_order_with_whiteouts_and_opaque_directories() -> Result {
    let root = tempfile::tempdir()?;
    apply_layer(
        layer(&[
            Item::Directory("etc", 0o755),
            Item::File("etc/kept", b"base", 0o644),
            Item::File("etc/removed", b"base", 0o644),
            Item::Directory("cache", 0o755),
            Item::File("cache/old", b"base", 0o644),
            Item::File("replaced", b"file", 0o644),
        ])?,
        root.path(),
        Owners::Dropped,
    )?;
    apply_layer(
        layer(&[
            Item::File("etc/.wh.removed", b"", 0o644),
            Item::File("cache/new", b"upper", 0o644),
            Item::File("cache/.wh..wh..opq", b"", 0o644),
            Item::Directory("replaced", 0o755),
        ])?,
        root.path(),
        Owners::Dropped,
    )?;
    assert_eq!(fs::read(root.path().join("etc/kept"))?, b"base");
    assert!(!root.path().join("etc/removed").exists());
    assert!(!root.path().join("cache/old").exists());
    assert_eq!(fs::read(root.path().join("cache/new"))?, b"upper");
    assert!(root.path().join("replaced").is_dir());
    Ok(())
}

#[test]
fn test_set_id_bits_and_devices_are_dropped_and_links_replace_files() -> Result {
    let root = tempfile::tempdir()?;
    apply_layer(
        layer(&[
            Item::File("tool", b"#!/bin/sh\n", 0o4755),
            Item::Device("console"),
            Item::File("target", b"data", 0o644),
        ])?,
        root.path(),
        Owners::Dropped,
    )?;
    apply_layer(
        layer(&[Item::Symlink("target", "tool")])?,
        root.path(),
        Owners::Dropped,
    )?;
    let mode = fs::metadata(root.path().join("tool"))?.permissions().mode();
    assert_eq!(mode & 0o7777, 0o755);
    assert!(!root.path().join("console").exists());
    assert!(fs::symlink_metadata(root.path().join("target"))?.is_symlink());
    Ok(())
}

#[test]
fn test_a_root_with_closed_directories_is_removed() -> Result {
    let root = tempfile::tempdir()?;
    let tree = root.path().join("tree");
    fs::create_dir_all(tree.join("locked/inner"))?;
    File::create(tree.join("locked/inner/file"))?;
    fs::set_permissions(tree.join("locked/inner"), fs::Permissions::from_mode(0o500))?;
    fs::set_permissions(tree.join("locked"), fs::Permissions::from_mode(0o500))?;
    remove_root(&tree)?;
    assert!(!tree.exists());
    remove_root(&tree)?;
    Ok(())
}
