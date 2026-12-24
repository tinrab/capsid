use std::{
    collections::BTreeMap,
    fs, io,
    net::SocketAddr,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use capsid_core::testing::Result;
use capsid_model::{
    NodeId,
    cluster::Labels,
    cluster_file::HostRole,
    release::{
        ARCHITECTURE, CAPSID, FIRECRACKER, GUEST_ASSETS, JAILER, RELEASE_FILE, RELEASE_SCHEMA,
        Release, ReleaseFile,
    },
};
use capsid_protocol::ContentDigest;
use ruzstd::encoding::{CompressionLevel, compress_to_vec};
use tempfile::TempDir;

use crate::{
    install::{
        mounts_under, packages,
        record::HostRecord,
        release,
        unit::{Edge, Setup},
    },
    version,
};

const VERSION: &str = "0.1.0-alpha.4";

// A test that runs until it is killed.
const WAITS: &str = "install::tests::test_waits_for_its_input_to_close";

// An unpacked release in `root`: the four files every release has, with a
// `release.json` that names them.
fn unpacked(root: &Path) -> Result<Release> {
    let mut files = BTreeMap::new();
    for (path, executable) in [
        (CAPSID, true),
        (FIRECRACKER, true),
        (JAILER, true),
        (GUEST_ASSETS, false),
    ] {
        let full = root.join(path);
        fs::create_dir_all(full.parent().ok_or("no parent")?)?;
        fs::write(&full, path.as_bytes())?;
        let mode = if executable { 0o755 } else { 0o644 };
        fs::set_permissions(&full, fs::Permissions::from_mode(mode))?;
        files.insert(
            path.to_owned(),
            ReleaseFile {
                digest: ContentDigest::of(path.as_bytes()),
                size_bytes: path.len().try_into()?,
                executable,
            },
        );
    }
    let release = Release {
        schema_version: RELEASE_SCHEMA,
        version: VERSION.to_owned(),
        architecture: ARCHITECTURE.to_owned(),
        formats: version::formats(),
        files,
    };
    fs::write(root.join(RELEASE_FILE), serde_json::to_vec(&release)?)?;
    Ok(release)
}

// The release in `root` as `release.py` packs it: a zstd tar whose entries sit
// under `capsid-VERSION/`.
fn archive(root: &Path) -> Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    builder.append_dir_all(format!("capsid-{VERSION}"), root)?;
    let tar = builder.into_inner()?;
    Ok(compress_to_vec(tar.as_slice(), CompressionLevel::Fastest))
}

// One host that is a controller and a worker, as `capsid install` makes
// with no flags.
fn single() -> Setup {
    Setup {
        role: HostRole::Controller,
        worker: true,
        seal_file: true,
        api_listen: None,
        ssh_listen: None,
        ingress: None,
        edge: None,
        labels: Labels::default(),
        taints: Labels::default(),
        args: Vec::new(),
    }
}

fn worker() -> Setup {
    Setup {
        role: HostRole::Worker,
        worker: true,
        seal_file: true,
        api_listen: None,
        ssh_listen: None,
        ingress: Some(SocketAddr::from(([10, 0, 0, 21], 7001))),
        edge: Some(Edge {
            listen: SocketAddr::from(([0, 0, 0, 0], 443)),
            acme: true,
        }),
        labels: "zone=a".parse().unwrap_or_default(),
        taints: Labels::default(),
        args: vec!["--cpu-overcommit".to_owned(), "2".to_owned()],
    }
}

fn exec_start(unit: &str) -> Option<&str> {
    unit.lines()
        .find_map(|line| line.strip_prefix("ExecStart="))
}

#[test]
fn test_a_single_host_runs_the_daemon_with_its_seal_file() {
    let unit = single().unit();
    assert_eq!(
        exec_start(&unit),
        Some(
            "\"/opt/capsid/current/bin/capsid\" \"daemon\" \"--guest-assets\" \"/opt/capsid/current/guest/builder.json\" \"--seal-file\" \"/etc/capsid/seal.key\""
        )
    );
    assert!(unit.contains("Environment=\"PATH=/opt/capsid/current/bin:/usr/local/sbin:"));
    assert!(unit.contains("Restart=on-failure\n"));
}

#[test]
fn test_a_controller_that_only_shares_open_has_no_seal_file() {
    let setup = Setup {
        seal_file: false,
        ..single()
    };
    assert!(!setup.unit().contains("--seal-file"));
    assert!(setup.validate().is_ok());
    let setup = Setup {
        seal_file: false,
        ..worker()
    };
    assert!(setup.validate().is_err());
}

#[test]
fn test_a_worker_unit_names_its_state_edge_and_passed_flags() {
    let unit = worker().unit();
    assert_eq!(
        exec_start(&unit),
        Some(
            "\"/opt/capsid/current/bin/capsid\" \"worker\" \"--state-dir\" \"/var/lib/capsid-worker\" \"--guest-assets\" \"/opt/capsid/current/guest/builder.json\" \"--ingress-endpoint\" \"10.0.0.21:7001\" \"--label\" \"zone=a\" \"--edge\" \"0.0.0.0:443\" \"--edge-acme\" \"--cpu-overcommit\" \"2\""
        )
    );
}

#[test]
fn test_a_controller_that_runs_nothing_says_no_worker() {
    let setup = Setup {
        worker: false,
        seal_file: true,
        api_listen: Some(SocketAddr::from(([10, 0, 0, 10], 7443))),
        ..single()
    };
    let command = setup.command();
    assert_eq!(command.last().map(String::as_str), Some("--no-worker"));
    assert!(
        command
            .windows(2)
            .any(|pair| pair == ["--api-listen", "10.0.0.10:7443"])
    );
}

#[test]
fn test_unit_arguments_keep_specifiers_variables_and_quotes() {
    let setup = Setup {
        args: vec!["--label=%h $HOME \"a\\b\"".to_owned()],
        ..single()
    };
    let unit = setup.unit();
    assert!(
        exec_start(&unit)
            .is_some_and(|line| line.ends_with(" \"--label=%%h $$HOME \\\"a\\\\b\\\"\""))
    );
}

#[test]
fn test_a_setup_with_a_line_break_is_refused() {
    let mut setup = worker();
    assert!(setup.validate().is_ok());
    setup.args.push("--label\nExecStartPre=/bin/sh".to_owned());
    assert!(setup.validate().is_err());
}

#[test]
fn test_an_unpacked_release_matches_its_manifest() -> Result {
    let root = TempDir::new()?;
    let release = unpacked(root.path())?;
    assert_eq!(release::open(root.path())?, release);
    Ok(())
}

#[test]
fn test_a_changed_file_is_refused() -> Result {
    let root = TempDir::new()?;
    unpacked(root.path())?;
    fs::write(root.path().join(FIRECRACKER), b"bin/firecrackex")?;
    assert!(release::open(root.path()).is_err());
    Ok(())
}

#[test]
fn test_a_file_that_lost_its_executable_bit_is_refused() -> Result {
    let root = TempDir::new()?;
    unpacked(root.path())?;
    fs::set_permissions(root.path().join(JAILER), fs::Permissions::from_mode(0o644))?;
    assert!(release::open(root.path()).is_err());
    Ok(())
}

#[test]
fn test_a_file_the_manifest_does_not_name_is_refused() -> Result {
    let root = TempDir::new()?;
    unpacked(root.path())?;
    fs::write(root.path().join("bin/extra"), b"extra")?;
    assert!(release::open(root.path()).is_err());
    Ok(())
}

#[test]
fn test_a_release_is_placed_once_under_its_version() -> Result {
    let source = TempDir::new()?;
    let releases = TempDir::new()?;
    let release = unpacked(source.path())?;
    for _ in 0..2 {
        release::place(source.path(), &release, releases.path())?;
        assert_eq!(release::open(&releases.path().join(VERSION))?, release);
    }
    Ok(())
}

#[test]
fn test_a_received_archive_is_checked_and_kept() -> Result {
    let source = TempDir::new()?;
    let releases = TempDir::new()?;
    let release = unpacked(source.path())?;
    let archive = archive(source.path())?;
    assert_eq!(
        release::receive(archive.as_slice(), releases.path())?,
        release
    );
    assert_eq!(release::open(&releases.path().join(VERSION))?, release);
    assert_eq!(
        release::receive(archive.as_slice(), releases.path())?,
        release
    );
    let left: Vec<PathBuf> = fs::read_dir(releases.path())?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<_>>()?;
    assert_eq!(left, [releases.path().join(VERSION)]);
    Ok(())
}

#[test]
fn test_a_received_archive_with_a_changed_file_is_not_kept() -> Result {
    let source = TempDir::new()?;
    let releases = TempDir::new()?;
    unpacked(source.path())?;
    fs::write(source.path().join(CAPSID), b"bin/capsix")?;
    let archive = archive(source.path())?;
    assert!(release::receive(archive.as_slice(), releases.path()).is_err());
    assert_eq!(fs::read_dir(releases.path())?.count(), 0);
    Ok(())
}

#[test]
fn test_a_sweep_keeps_named_releases_and_those_in_use() -> Result {
    let releases = TempDir::new()?;
    for version in ["1", "2", "3"] {
        fs::create_dir(releases.path().join(version))?;
    }
    let program = releases.path().join("2/sleep");
    // A process of its own copies it: a child that another test starts meanwhile
    // would inherit a descriptor of ours that writes the file, and nothing can
    // run a file that is open for writing.
    let copied = Command::new("cp")
        .arg(fs::canonicalize("/proc/self/exe")?)
        .arg(&program)
        .status()?;
    assert!(copied.success());
    // The test binary, started from release 2, waits to be killed.
    let mut running = Command::new(&program)
        .args(["--ignored", "--exact", WAITS])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()?;
    release::sweep(releases.path(), [&"3".to_owned()].into_iter())?;
    let left = |version: &str| releases.path().join(version).exists();
    assert_eq!([left("1"), left("2"), left("3")], [false, true, true]);
    running.kill()?;
    running.wait()?;
    release::sweep(releases.path(), [&"3".to_owned()].into_iter())?;
    assert!(!left("2"));
    Ok(())
}

#[test]
#[ignore = "requires the sweep test, which starts it"]
fn test_waits_for_its_input_to_close() -> Result {
    io::stdin().read_line(&mut String::new())?;
    Ok(())
}

#[test]
fn test_archive_paths_stay_inside_the_release() -> Result {
    assert_eq!(release::inside(Path::new("capsid-1"))?, None);
    assert_eq!(
        release::inside(Path::new("capsid-1/bin/capsid"))?,
        Some(PathBuf::from("bin/capsid"))
    );
    for name in [
        "capsid-1/../etc/passwd",
        "/capsid-1/bin",
        "./bin",
        "capsid-1/bin/..",
    ] {
        assert!(release::inside(Path::new(name)).is_err(), "{name}");
    }
    Ok(())
}

#[test]
fn test_a_host_record_reads_back_and_refuses_another_schema() -> Result {
    let record = HostRecord::create(VERSION, &worker(), Some(NodeId::new()));
    let bytes = serde_json::to_vec(&record)?;
    assert_eq!(HostRecord::parse(&bytes)?, record);
    let mut other = serde_json::to_value(&record)?;
    other["schema_version"] = serde_json::json!(record.schema_version + 1);
    assert!(HostRecord::parse(&serde_json::to_vec(&other)?).is_err());
    Ok(())
}

#[test]
fn test_a_role_refuses_the_flags_of_the_other() {
    let listen = Some(SocketAddr::from(([10, 0, 0, 10], 7443)));
    let mut setup = worker();
    setup.api_listen = listen;
    assert!(setup.validate().is_err());
    let mut setup = single();
    setup.ingress = listen;
    assert!(setup.validate().is_err());
}

#[test]
fn test_passed_flags_cannot_repeat_the_written_ones() {
    for flag in ["--seal-file", "--edge=0.0.0.0:443", "--socket"] {
        let setup = Setup {
            args: vec![flag.to_owned(), "x".to_owned()],
            ..single()
        };
        assert!(setup.validate().is_err(), "{flag}");
    }
    let setup = Setup {
        args: vec![
            "--edge-certificates".to_owned(),
            "/etc/capsid/tls".to_owned(),
        ],
        ..single()
    };
    assert!(setup.validate().is_ok());
}

#[test]
fn test_os_release_names_debian_and_ubuntu() {
    assert!(packages::debian_like(
        "NAME=\"Ubuntu\"\nID=ubuntu\nID_LIKE=debian\n"
    ));
    assert!(packages::debian_like(
        "ID=linuxmint\nID_LIKE=\"ubuntu debian\"\n"
    ));
    assert!(packages::debian_like("ID=debian\n"));
    assert!(!packages::debian_like(
        "ID=fedora\nID_LIKE=\"rhel centos\"\n"
    ));
    assert!(!packages::debian_like("ID=nixos\n"));
}

#[test]
fn test_a_purge_finds_mounts_under_the_state() {
    let mountinfo = "\
22 1 8:1 / / rw - ext4 /dev/sda1 rw
40 22 0:50 / /var/lib/capsid/jail/a rw - tmpfs tmpfs rw
41 22 0:51 / /var/lib/capsid-workers rw - tmpfs tmpfs rw
42 22 0:52 / /var/lib/capsid-worker rw - tmpfs tmpfs rw
";
    assert_eq!(
        mounts_under(mountinfo, &["/var/lib/capsid", "/var/lib/capsid-worker"]),
        ["/var/lib/capsid/jail/a", "/var/lib/capsid-worker"]
    );
}
