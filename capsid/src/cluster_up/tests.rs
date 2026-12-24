use std::{fs, path::Path, process::Command};

use capsid_core::testing::Result;
use capsid_identity::{Certificate, ControlTransport, Identity, Info, MemberInfo, Membership};
use capsid_model::{
    ClusterId, NodeId,
    cluster::Role,
    cluster_file::{ClusterFile, HostRole},
    release::Formats,
    time::UnixMillis,
    versions,
};
use capsid_protocol::ContentDigest;

use crate::{
    cluster_up::{
        host::printable,
        plan::{Action, plan, setup},
        probe::{Probe, parse, print_cluster},
    },
    install::{record::HostRecord, unit::Setup},
    version::{self, VERSION},
};

const CLUSTER: &str = r#"
name = "prod"

[[host]]
name = "c1"
address = "10.0.0.10"
role = "controller"
edge = true

[[host]]
name = "w1"
address = "10.0.0.21"
role = "worker"
labels = { zone = "a" }
"#;

const CLUSTER_ID: &str = "6f1c4a52-30f7-4a53-9d0b-0c5f6f1f4a10";

const SECOND_WORKER: &str = r#"
[[host]]
name = "w2"
address = "10.0.0.22"
role = "worker"
"#;

fn file(text: &str) -> Result<ClusterFile> {
    Ok(ClusterFile::parse(Path::new("cluster.toml"), text)?)
}

fn digest(setup: &Setup) -> String {
    ContentDigest::of(setup.unit().as_bytes()).hex().to_owned()
}

// A host that a run of `cluster up` with this file left behind.
fn applied(file: &ClusterFile, name: &str) -> Result<Probe> {
    let host = file
        .hosts
        .iter()
        .find(|host| host.name.as_str() == name)
        .ok_or("no such host")?;
    let setup = setup(file, host)?;
    let record = HostRecord::create(VERSION, &setup, Some(NodeId::new()));
    Ok(Probe {
        current: Some(VERSION.to_owned()),
        has_release: true,
        joined: Some(host.role),
        cluster: Some(CLUSTER_ID.parse()?),
        has_controller_state: host.role == HostRole::Controller,
        active: true,
        unit_digest: Some(digest(&setup)),
        record: Some(record),
        ..Probe::default()
    })
}

fn actions(file: &ClusterFile, probes: &[Probe]) -> Result<Vec<Vec<Action>>> {
    Ok(plan(file, probes, false)?
        .into_iter()
        .map(|host| host.actions)
        .collect())
}

fn refusal(file: &ClusterFile, probes: &[Probe]) -> String {
    match plan(file, probes, false) {
        Ok(plan) => format!("{plan:?}"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn test_fresh_hosts_start_a_cluster_and_join_it() -> Result {
    let file = file(CLUSTER)?;
    assert_eq!(
        actions(&file, &[Probe::default(), Probe::default()])?,
        [
            vec![Action::CopyRelease, Action::Install, Action::StartCluster],
            vec![Action::CopyRelease, Action::Install, Action::Join],
        ]
    );
    Ok(())
}

#[test]
fn test_a_second_run_changes_nothing() -> Result {
    let file = file(CLUSTER)?;
    let probes = [applied(&file, "c1")?, applied(&file, "w1")?];
    assert_eq!(actions(&file, &probes)?, [vec![], vec![]]);
    Ok(())
}

#[test]
fn test_a_changed_flag_restarts_only_its_host_and_a_changed_label_none() -> Result {
    let before = file(CLUSTER)?;
    let probes = [applied(&before, "c1")?, applied(&before, "w1")?];
    let flag = "labels = { zone = \"a\" }\nargs = [\"--cpu-overcommit\", \"2\"]";
    let after = file(&CLUSTER.replace("labels = { zone = \"a\" }", flag))?;
    assert_eq!(actions(&after, &probes)?, [vec![], vec![Action::Restart]]);

    // The leader keeps the labels, and `up` asks it for them.
    let after = file(&CLUSTER.replace("zone = \"a\"", "zone = \"b\""))?;
    assert_eq!(actions(&after, &probes)?, [vec![], vec![]]);
    Ok(())
}

#[test]
fn test_an_edited_unit_is_written_again_and_a_stopped_daemon_starts() -> Result {
    let file = file(CLUSTER)?;
    let mut probes = [applied(&file, "c1")?, applied(&file, "w1")?];
    probes[0].unit_digest = Some("0".repeat(64));
    probes[1].active = false;
    assert_eq!(
        actions(&file, &probes)?,
        [vec![Action::Restart], vec![Action::Start]]
    );
    Ok(())
}

#[test]
fn test_a_new_host_joins_the_cluster_that_exists() -> Result {
    let file = file(&format!("{CLUSTER}{SECOND_WORKER}"))?;
    let probes = [
        applied(&file, "c1")?,
        applied(&file, "w1")?,
        Probe::default(),
    ];
    assert_eq!(
        actions(&file, &probes)?[2],
        [Action::CopyRelease, Action::Install, Action::Join]
    );
    Ok(())
}

#[test]
fn test_a_controller_that_the_cluster_replaced_joins_it_again() -> Result {
    let file = file(
        &format!("{CLUSTER}{SECOND_WORKER}").replace("role = \"worker\"", "role = \"controller\""),
    )?;
    let mut replaced = applied(&file, "w1")?;
    replaced.joined = None;
    replaced.replaced = true;
    let mut probes = [applied(&file, "c1")?, replaced, applied(&file, "w2")?];
    assert_eq!(
        actions(&file, &probes)?,
        [vec![], vec![Action::Install, Action::Join], vec![]]
    );

    probes[1].cluster = Some(ClusterId::new());
    assert!(refusal(&file, &probes).contains("w1: it belongs to another cluster than c1"));
    Ok(())
}

#[test]
fn test_hosts_the_file_cannot_be_applied_to_are_all_named() -> Result {
    let file = file(CLUSTER)?;
    let lacking = Probe {
        problems: vec!["it has no /dev/kvm".to_owned()],
        ..Probe::default()
    };
    let other = Probe {
        current: Some("0.0.1".to_owned()),
        ..Probe::default()
    };
    let refusal = refusal(&file, &[lacking, other]);
    assert!(refusal.contains("c1: it has no /dev/kvm"), "{refusal}");
    assert!(refusal.contains("w1: it has Capsid 0.0.1"), "{refusal}");
    Ok(())
}

#[test]
fn test_a_role_change_a_foreign_member_and_a_lone_controller_are_refused() -> Result {
    let file = file(CLUSTER)?;
    let controller = applied(&file, "c1")?;
    let worker = applied(&file, "w1")?;
    let changed = refusal(&file, &[controller.clone(), controller]);
    assert!(
        changed.contains("w1: it has another role now, controller"),
        "{changed}"
    );
    let foreign = refusal(&file, &[Probe::default(), worker]);
    assert!(foreign.contains("w1: it belongs to a cluster"), "{foreign}");

    let three = self::file(
        &format!("{CLUSTER}{SECOND_WORKER}").replace("role = \"worker\"", "role = \"controller\""),
    )?;
    let alone = Probe {
        has_controller_state: true,
        ..Probe::default()
    };
    let lone = refusal(&three, &[Probe::default(), alone.clone(), Probe::default()]);
    assert!(lone.contains("w1: it already runs a Capsid"), "{lone}");
    // The controller that starts the cluster keeps what it has.
    assert!(plan(&three, &[alone, Probe::default(), Probe::default()], false).is_ok());
    Ok(())
}

#[test]
fn test_hosts_of_another_cluster_are_all_named_before_anything_changes() -> Result {
    let file = file(&format!("{CLUSTER}{SECOND_WORKER}"))?;
    let mut probes = [
        applied(&file, "c1")?,
        applied(&file, "w1")?,
        applied(&file, "w2")?,
    ];
    probes[1].cluster = Some(ClusterId::new());
    probes[2].cluster = None;
    let refused = refusal(&file, &probes);
    assert!(
        refused.contains("w1: it belongs to another cluster than c1"),
        "{refused}"
    );
    assert!(
        refused.contains("w2: it doesn't say which cluster"),
        "{refused}"
    );
    assert!(!refused.contains("c1: "), "{refused}");
    Ok(())
}

#[test]
fn test_the_probe_reads_the_cluster_of_either_membership_file() -> Result {
    let cluster = ClusterId::new();
    let info = Info {
        schema_version: versions::STATE_RECORD,
        id: cluster,
        ca_certificate: "certificate".to_owned(),
        control_transport: ControlTransport::Tcp,
        libp2p: None,
        controllers: Vec::new(),
    };
    let controller = Identity {
        info: info.clone(),
        ca_key: "key".to_owned(),
        node: NodeId::new(),
        endpoint: None,
    };
    let worker = Membership {
        cluster: info,
        key: "key".to_owned(),
        certificate: Certificate {
            member: MemberInfo {
                cluster,
                node: NodeId::new(),
                role: Role::Worker,
                expires_at: UnixMillis::now(),
                certificate_sha256: "0".repeat(64).parse()?,
            },
            certificate: "certificate".to_owned(),
        },
    };
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("membership.json");
    for contents in [
        serde_json::to_vec(&controller)?,
        serde_json::to_vec(&worker)?,
        serde_json::to_vec_pretty(&worker)?,
    ] {
        fs::write(&file, contents)?;
        let printed = Command::new("sh")
            .args(["-c", &print_cluster(&file)])
            .output()?;
        assert_eq!(
            String::from_utf8(printed.stdout)?,
            format!("cluster={cluster}\n")
        );
    }
    Ok(())
}

#[test]
fn test_a_controller_serves_ssh_where_the_file_says() -> Result {
    let file = file(&CLUSTER.replace("edge = true", "edge = true\nssh_listen = \"0.0.0.0:2222\""))?;
    let unit = setup(&file, &file.hosts[0])?.unit();
    assert!(unit.contains("\"--ssh-listen\" \"0.0.0.0:2222\""), "{unit}");
    Ok(())
}

// The host after another release with these formats installed it.
fn on_release(mut probe: Probe, formats: &Formats) -> Result<Probe> {
    probe.current = Some("0.0.1".to_owned());
    probe.has_release = false;
    probe.installed = Some(serde_json::from_value(serde_json::json!({
        "version": "0.0.1",
        "formats": formats,
    }))?);
    Ok(probe)
}

#[test]
fn test_an_upgrade_is_asked_for_and_needs_equal_formats() -> Result {
    let file = file(CLUSTER)?;
    let same = version::formats();
    let old = [
        on_release(applied(&file, "c1")?, &same)?,
        on_release(applied(&file, "w1")?, &same)?,
    ];
    let refused = refusal(&file, &old);
    assert!(
        refused.contains("c1: it runs Capsid 0.0.1; --upgrade"),
        "{refused}"
    );
    let upgraded: Vec<Vec<Action>> = plan(&file, &old, true)?
        .into_iter()
        .map(|host| host.actions)
        .collect();
    assert_eq!(
        upgraded,
        vec![vec![Action::CopyRelease, Action::Upgrade]; 2]
    );

    let changed = Formats {
        store_schema: same.store_schema - 1,
        ..same
    };
    let mut other = old;
    other[1] = on_release(applied(&file, "w1")?, &changed)?;
    let Err(error) = plan(&file, &other, true) else {
        return Err("accepted another store schema".into());
    };
    let error = error.to_string();
    assert!(
        error.contains("w1: Capsid 0.0.1 can't be upgraded"),
        "{error}"
    );
    assert!(error.contains("store_schema from"), "{error}");
    assert!(!error.contains("c1:"), "{error}");
    Ok(())
}

#[test]
fn test_a_probe_reads_what_a_host_answers() -> Result {
    let file = file(CLUSTER)?;
    let record = applied(&file, "w1")?.record.ok_or("no record")?;
    let digest = digest(&record.setup);
    let answer = format!(
        "arch=x86_64\nsystemd=\nkvm=\nos=ID=ubuntu\nos=ID=debian\nmissing=dnsmasq\ncurrent={VERSION}\nrelease=\njoined=worker\ncluster={CLUSTER_ID}\nactive=\nunit={digest}  -\nrecord\n{}\ncurrent-release\n",
        serde_json::to_string_pretty(&record)?
    );
    let probe = parse(answer.as_bytes())?;
    assert!(probe.problems.is_empty(), "{:?}", probe.problems);
    assert_eq!(probe.joined, Some(HostRole::Worker));
    assert_eq!(probe.cluster, Some(CLUSTER_ID.parse()?));
    assert_eq!(probe.unit_digest, Some(digest));
    assert_eq!(probe.record, Some(record));
    assert!(probe.active && probe.has_release);

    let fedora =
        parse(b"arch=aarch64\nsystemd=\nos=ID=fedora\nmissing=nft\nrecord\n\ncurrent-release\n")?;
    assert_eq!(fedora.problems.len(), 3, "{:?}", fedora.problems);
    assert!(parse(b"arch=x86_64\nsyst").is_err());
    Ok(())
}

#[test]
fn test_a_host_cannot_steer_the_terminal() {
    assert_eq!(printable(b"\x1b[2J ok\r\n"), "[2J ok");
}
