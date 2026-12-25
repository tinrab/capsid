use capsid_core::testing::Result;

use super::*;

fn formats() -> Formats {
    Formats {
        api: 1,
        cluster_protocol: 4,
        store_schema: 35,
        raft_log: 1,
        state_record: 3,
        checkpoint: 6,
        snapshot: 1,
        artifact_cache: 1,
        preparation_storage: 1,
        preparation_guard: 1,
        disk_record: 1,
        segment_log: 1,
        durable_storage: 1,
        guest_protocol: 12,
        builder_protocol: 3,
        peer_network: 2,
        host_record: 1,
        prepared_image: 4,
        container_image: 3,
        workspace_journal: 1,
        peer_identity: 1,
        peer_memory: 2,
    }
}

fn release() -> Release {
    let file = |executable| ReleaseFile {
        digest: ContentDigest::of(b"x"),
        size_bytes: 1,
        executable,
    };
    Release {
        schema_version: RELEASE_SCHEMA,
        version: "0.1.0-alpha.4".to_owned(),
        architecture: ARCHITECTURE.to_owned(),
        formats: formats(),
        files: BTreeMap::from([
            (CAPSID.to_owned(), file(true)),
            (FIRECRACKER.to_owned(), file(true)),
            (JAILER.to_owned(), file(true)),
            (GUEST_ASSETS.to_owned(), file(false)),
            ("guest/abc-vmlinux".to_owned(), file(false)),
        ]),
    }
}

#[test]
fn test_a_release_names_its_files_inside_it() -> Result {
    release().validate()?;
    for path in [
        "",
        "/etc/passwd",
        "../bin/capsid",
        "bin/../capsid",
        "./bin/x",
        "bin//x",
        "bin/",
        RELEASE_FILE,
    ] {
        let mut changed = release();
        changed
            .files
            .insert(path.to_owned(), changed.files[CAPSID].clone());
        assert!(changed.validate().is_err(), "{path:?}");
    }
    Ok(())
}
