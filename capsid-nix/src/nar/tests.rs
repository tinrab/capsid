use std::io::Cursor;

use tar::Archive;

use super::*;

// One `str(..)` of the format: the length, the bytes, zeros to 8.
fn string(bytes: &[u8]) -> Vec<u8> {
    let mut out = (bytes.len() as u64).to_le_bytes().to_vec();
    out.extend_from_slice(bytes);
    out.resize(out.len().next_multiple_of(8), 0);
    out
}

fn tokens(parts: &[&[u8]]) -> Vec<u8> {
    parts.iter().flat_map(|part| string(part)).collect()
}

fn file(contents: &[u8], executable: bool) -> Vec<u8> {
    let mut out = tokens(&[b"(", b"type", b"regular"]);
    if executable {
        out.extend(tokens(&[b"executable", b""]));
    }
    out.extend(tokens(&[b"contents", contents, b")"]));
    out
}

fn link(target: &[u8]) -> Vec<u8> {
    tokens(&[b"(", b"type", b"symlink", b"target", target, b")"])
}

fn directory(entries: &[(&[u8], Vec<u8>)]) -> Vec<u8> {
    let mut out = tokens(&[b"(", b"type", b"directory"]);
    for (name, node) in entries {
        out.extend(tokens(&[b"entry", b"(", b"name", name, b"node"]));
        out.extend(node);
        out.extend(tokens(&[b")"]));
    }
    out.extend(tokens(&[b")"]));
    out
}

fn archive(root: Vec<u8>) -> Vec<u8> {
    let mut out = string(MAGIC);
    out.extend(root);
    out
}

fn sample() -> Vec<u8> {
    archive(directory(&[
        (
            b"bin",
            directory(&[(b"hello", file(b"#!/bin/sh\necho hi\n", true))]),
        ),
        (b"lib", link(b"bin")),
        (b"readme", file(b"read me", false)),
    ]))
}

#[derive(Default)]
struct Recorded(Vec<String>);

impl Sink for Recorded {
    fn directory(&mut self, path: &str) -> Result<()> {
        self.0.push(format!("d {path}"));
        Ok(())
    }

    fn file(
        &mut self,
        path: &str,
        executable: bool,
        size: u64,
        contents: &mut dyn Read,
    ) -> Result<()> {
        let mut text = String::new();
        contents.read_to_string(&mut text)?;
        assert_eq!(text.len() as u64, size);
        self.0.push(format!("f {path} {executable} {text:?}"));
        Ok(())
    }

    fn symlink(&mut self, path: &str, target: &str) -> Result<()> {
        self.0.push(format!("l {path} {target}"));
        Ok(())
    }
}

#[test]
fn test_a_nar_becomes_a_tar_owned_by_root_and_read_only() -> Result<()> {
    let mut builder = Builder::new(Vec::new());
    read(
        Cursor::new(sample()),
        &mut TarSink::new(&mut builder, "nix/store/0000-sample"),
    )?;
    let bytes = builder.into_inner()?;
    let mut entries = Vec::new();
    for entry in Archive::new(Cursor::new(bytes)).entries()? {
        let entry = entry?;
        let header = entry.header();
        assert_eq!((header.uid()?, header.gid()?, header.mtime()?), (0, 0, 1));
        let link = entry
            .link_name()?
            .map_or_else(String::new, |target| target.display().to_string());
        entries.push(format!(
            "{} {:o} {link}",
            entry.path()?.display(),
            header.mode()?
        ));
    }
    assert_eq!(
        entries,
        [
            "nix/store/0000-sample 555 ",
            "nix/store/0000-sample/bin 555 ",
            "nix/store/0000-sample/bin/hello 555 ",
            "nix/store/0000-sample/lib 777 bin",
            "nix/store/0000-sample/readme 444 ",
        ]
    );
    Ok(())
}

#[test]
fn test_a_nar_that_breaks_the_format_is_refused() {
    let unsorted = archive(directory(&[
        (b"b", file(b"", false)),
        (b"a", file(b"", false)),
    ]));
    let repeated = archive(directory(&[
        (b"a", file(b"", false)),
        (b"a", file(b"", false)),
    ]));
    let dots = archive(directory(&[(b"..", file(b"", false))]));
    let slash = archive(directory(&[(b"a/b", file(b"", false))]));
    let empty = archive(directory(&[(b"", file(b"", false))]));
    let mut trailing = sample();
    trailing.extend(string(b"more"));
    let mut padded = archive(file(b"abc", false));
    // The first byte of the padding after "abc".
    let at = padded.len() - string(b")").len() - 5;
    padded[at] = 1;
    let mut truncated = sample();
    truncated.truncate(truncated.len() - 8);
    let wrong_magic = [string(b"nix-archive-2"), file(b"", false)].concat();
    for (name, bytes) in [
        ("unsorted", unsorted),
        ("repeated", repeated),
        ("dots", dots),
        ("slash", slash),
        ("empty", empty),
        ("trailing", trailing),
        ("padded", padded),
        ("truncated", truncated),
        ("wrong_magic", wrong_magic),
    ] {
        assert!(
            read(Cursor::new(bytes), &mut Recorded::default()).is_err(),
            "{name}"
        );
    }
}
