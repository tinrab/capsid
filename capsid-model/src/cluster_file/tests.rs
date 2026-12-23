use capsid_core::{ErrorReport, testing::Result};

use super::*;

const CLUSTER: &str = r#"
name = "prod"

[api]
host = "capsid.example.com"

[acme]
email = "ops@example.com"
agree_terms = true

[[host]]
name = "c1"
ssh = "admin@c1.example.com"
address = "10.0.0.10"
role = "controller"
edge = true
labels = { zone = "a" }

[[host]]
name = "w1"
address = "10.0.0.21"
role = "worker"
ingress_port = 7101
args = ["--cpu-overcommit", "2"]
"#;

fn parse(text: &str) -> Result<ClusterFile> {
    Ok(ClusterFile::parse(Path::new("cluster.toml"), text)?)
}

#[test]
fn test_a_cluster_file_fills_in_ports_and_destinations() -> Result {
    let file = parse(CLUSTER)?;
    let [controller, worker] = file.hosts.as_slice() else {
        return Err("not two hosts".into());
    };
    assert_eq!(controller.ssh(), "ssh://admin@c1.example.com");
    assert_eq!(controller.cluster_endpoint(), "10.0.0.10:7000".parse()?);
    assert_eq!(controller.api_endpoint(), "10.0.0.10:7443".parse()?);
    assert_eq!(controller.edge_listen(), Some("0.0.0.0:443".parse()?));
    assert!(controller.worker);
    assert_eq!(worker.ssh(), "ssh://root@10.0.0.21");
    assert_eq!(worker.ingress_endpoint(), "10.0.0.21:7101".parse()?);
    assert_eq!(worker.edge_listen(), None);
    assert_eq!(
        file.acme.map(|acme| acme.spec().directory),
        Some(LETS_ENCRYPT.to_owned())
    );
    Ok(())
}

#[test]
fn test_a_cluster_file_refuses_what_no_cluster_can_be() -> Result {
    let second = |role: &str, rest: &str| {
        format!(
            "{CLUSTER}\n[[host]]\nname = \"x\"\naddress = \"10.0.0.30\"\nrole = \"{role}\"\n{rest}\n"
        )
    };
    for (text, reason) in [
        (second("controller", ""), "1, 3, or 5 controllers"),
        (second("worker", "worker = false"), "for controllers"),
        (second("worker", "api_port = 1"), "for controllers"),
        (
            second("worker", "ssh_listen = \"0.0.0.0:2222\""),
            "for controllers",
        ),
        (
            second("worker", "edge_listen = \"0.0.0.0:80\""),
            "edge = true",
        ),
        (
            second("worker", "ssh = \"10.0.0.21\"\nregion = 1"),
            "unknown field",
        ),
        (CLUSTER.replace("10.0.0.21", "10.0.0.10"), "of another host"),
        (CLUSTER.replace("10.0.0.21", "0.0.0.0"), "reach this one"),
        (CLUSTER.replace("10.0.0.21", "127.0.0.1"), "reach this one"),
        (CLUSTER.replace("10.0.0.21", "203.0.113.7"), "10.0.0.0/8"),
        (CLUSTER.replace("10.0.0.21", "100.64.0.7"), "10.0.0.0/8"),
        (CLUSTER.replace("\"w1\"", "\"c1\""), "of another host"),
        (CLUSTER.replace("edge = true", ""), "edge = true"),
        (
            CLUSTER.replace("agree_terms = true", "agree_terms = false"),
            "terms",
        ),
        (
            CLUSTER.replace("edge = true", "worker = false\nedge = true"),
            "worker = false",
        ),
    ] {
        let Err(error) = parse(&text) else {
            return Err(format!("accepted, though: {reason}").into());
        };
        let message = error.report().to_string();
        assert!(message.contains(reason), "{message}");
    }
    Ok(())
}
