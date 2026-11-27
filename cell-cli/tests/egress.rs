use std::{
    error::Error,
    fs,
    os::unix::fs::PermissionsExt,
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

use cell::store::NewInstance;
use cell_model::time::UnixMillis;
use serde_json::{Value, json};
use cell_model::api::route;

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn cli(socket: &std::path::Path, args: &[&str]) -> std::io::Result<Output> {
    Command::new(env!("CARGO_BIN_EXE_cell"))
        .arg("--socket")
        .arg(socket)
        .args(["egress"])
        .args(args)
        .output()
}

fn successful(output: Output) -> Result<Value, Box<dyn Error>> {
    if !output.status.success() {
        return Err(format!(
            "egress command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(serde_json::from_slice(&output.stdout)?)
}

#[test]
fn test_catalogue_commands_preserve_pins_and_replay_through_the_daemon()
-> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    let binaries = root.path().join("bin");
    fs::create_dir(&binaries)?;
    // These satisfy tool selection. Catalogue administration launches no VM.
    for name in ["firecracker", "jailer"] {
        fs::write(binaries.join(name), b"unused tool fixture")?;
    }
    let state = root.path().join("node");
    let socket = root.path().join("api.sock");
    let log = root.path().join("daemon.log");
    let mut daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_cell"))
            .arg("--socket")
            .arg(&socket)
            .args(["daemon", "--state-dir"])
            .arg(&state)
            .arg("--diagnostic-unjailed")
            .env("PATH", &binaries)
            .env_remove("CELL_GUEST_ASSETS")
            .stdout(Stdio::null())
            .stderr(fs::File::create(&log)?)
            .spawn()?,
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if cli(&socket, &["ls"])?.status.success() {
            break;
        }
        if daemon.0.try_wait()?.is_some() || Instant::now() >= deadline {
            return Err(format!(
                "catalogue daemon did not start: {}",
                fs::read_to_string(&log)?
            )
            .into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let definition = root.path().join("policy.json");
    let spec = json!({
        "kind":"policy", "spec":{
            "permissions":[{"destination":{"host":"example.com","port":443},"operation":"connect"}],
            "limits":{"concurrent":2,"requests":10,"bytes":1024,"lifetime_seconds":60,"idle_seconds":10}
        }
    });
    fs::write(&definition, serde_json::to_vec(&spec)?)?;
    let definition = definition.to_str().ok_or("non-UTF8 fixture path")?;
    let request = cell_model::RequestId::new().to_string();
    let first = successful(cli(
        &socket,
        &[
            "put",
            "agent",
            "--file",
            definition,
            "--request-id",
            &request,
        ],
    )?)?;
    assert_eq!(successful(cli(&socket, &["inspect", "agent"])?)?, first);
    let reference = format!(
        "{}:{}",
        first["reference"]["id"]
            .as_str()
            .ok_or("missing identity")?,
        first["reference"]["revision"]
    );
    let second = successful(cli(
        &socket,
        &["put", "agent", "--file", definition, "--expect", &reference],
    )?)?;
    assert_eq!(second["reference"]["revision"], 2);
    assert_eq!(
        successful(cli(
            &socket,
            &[
                "put",
                "agent",
                "--file",
                definition,
                "--request-id",
                &request
            ]
        )?)?,
        first
    );
    assert_eq!(successful(cli(&socket, &["inspect", "agent"])?)?, second);
    assert!(!cli(&socket, &["rm", &reference])?.status.success());
    let current = format!(
        "{}:2",
        first["reference"]["id"]
            .as_str()
            .ok_or("missing identity")?
    );
    successful(cli(&socket, &["rm", &current])?)?;
    assert_eq!(successful(cli(&socket, &["ls"])?)?, json!([]));
    assert_eq!(successful(cli(&socket, &["inspect", &reference])?)?, first);
    Ok(())
}

#[tokio::test]
async fn test_local_authority_authenticates_the_node_and_cleans_up_stopped_dispatch()
-> Result<(), Box<dyn Error>> {
    use cell::{
        egress::{
            access::{Definition, Destination, Operation},
            grants::{Action, Handle, Issue, Outcome, Reply, Request, Response, Scope, Target},
        },
        store::{ControllerStore, WorkerJournal},
    };
    use cell_model::{InstanceSpec, OperationKind, RequestId};

    let root = tempfile::tempdir()?;
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    let state = root.path().join("node");
    fs::create_dir(&state)?;
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700))?;
    let node = WorkerJournal::open(&state.join("worker.db"))?.node_id()?;
    let mut store = ControllerStore::open(&state.join("controller.db"))?;
    let definition: Definition = serde_json::from_value(json!({
        "kind":"policy", "spec":{
            "permissions":[{"destination":{"host":"example.com","port":443},"operation":"connect"}],
            "limits":{"concurrent":2,"requests":10,"bytes":1024,"lifetime_seconds":60,"idle_seconds":10}
        }
    }))?;
    let policy = store.put_egress(RequestId::new(), "agent", None, definition)?;
    let spec: InstanceSpec = serde_json::from_value(json!({
        "name":"stopped-agent", "image":"unused", "argv":["/bin/true"], "environment":{},
        "resources":cell_model::Resources::default(),
        "egress":cell_model::EgressPolicy::Restricted(policy.reference)
    }))?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let now = i64::try_from(UnixMillis::now().as_ms())?;
    let grant = store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: Scope {
                cluster: None,
                node,
                instance: instance.id,
                attempt: instance.attempt,
            },
        },
        now,
    )?;
    let handle = Handle {
        grant: grant.id,
        scope: grant.scope.clone(),
    };
    let id = RequestId::new();
    store.reserve_egress_operation(
        id,
        &handle,
        Target::Proxy {
            destination: Destination::authority("example.com:443", None)?,
            operation: Operation::Connect,
        },
        now,
    )?;
    store.reserve_egress_bytes(id, &handle, 7, now)?;
    store.dispatch_egress_operation(id, &handle, now)?;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    drop(store);

    let binaries = root.path().join("bin");
    fs::create_dir(&binaries)?;
    for name in ["firecracker", "jailer"] {
        fs::write(binaries.join(name), b"unused tool fixture")?;
    }
    let socket = root.path().join("api.sock");
    let log = root.path().join("daemon.log");
    let mut daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_cell"))
            .arg("--socket")
            .arg(&socket)
            .args(["daemon", "--state-dir"])
            .arg(&state)
            .arg("--diagnostic-unjailed")
            .env("PATH", &binaries)
            .env_remove("CELL_GUEST_ASSETS")
            .stdout(Stdio::null())
            .stderr(fs::File::create(&log)?)
            .spawn()?,
    );
    let client = cell::client::Client::new(socket.clone());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if client.get::<Value>(route::EGRESS).await.is_ok() {
            break;
        }
        if daemon.0.try_wait()?.is_some() || Instant::now() >= deadline {
            return Err(format!(
                "authority daemon did not start: {}",
                fs::read_to_string(&log)?
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut forged = handle.clone();
    forged.scope.node = cell_model::NodeId::new();
    assert!(
        client
            .post::<_, Response>(
                route::EGRESS_LOCAL,
                &Request {
                    handle: forged,
                    action: Action::Close {
                        id,
                        outcome: Outcome::Uncertain
                    },
                }
            )
            .await
            .is_err()
    );
    let response: Response = client
        .post(
            route::EGRESS_LOCAL,
            &Request {
                handle: handle.clone(),
                action: Action::Close {
                    id,
                    outcome: Outcome::Uncertain,
                },
            },
        )
        .await?;
    assert!(response.now_ms >= now);
    let grant_id = grant.id.to_string();
    let details = successful(cli(&socket, &["grant", &grant_id, "--details"])?)
        .map_err(|error| format!("grant inspection: {error}"))?;
    assert_eq!(details["grant"]["scope"]["node"], node.to_string());
    assert_eq!(details["remaining"]["bytes"], 1017);
    let current = successful(cli(&socket, &["status", "stopped-agent"])?)
        .map_err(|error| format!("current attempt inspection: {error}"))?;
    assert_eq!(current["grant"]["id"], grant_id);
    assert_eq!(
        current["grant"]["scope"]["attempt"],
        instance.attempt.to_string()
    );
    assert_eq!(
        details["policy"]["permissions"][0]["destination"]["host"],
        "example.com"
    );
    let page = successful(cli(
        &socket,
        &["operations", &grant_id, "--state", "uncertain"],
    )?)
    .map_err(|error| format!("operation inspection: {error}"))?;
    assert_eq!(
        page["operations"]
            .as_array()
            .ok_or("missing operations")?
            .len(),
        1
    );
    assert_eq!(page["operations"][0]["id"], id.to_string());
    assert_eq!(
        page["operations"][0]["state"],
        json!({"kind":"closed", "outcome":"uncertain"})
    );
    assert!(
        !cli(&socket, &["operations", &grant_id, "--state", "unknown"])?
            .status
            .success()
    );
    let Reply::Reservation(reservation) = response.reply else {
        return Err("cleanup reply was not a reservation".into());
    };
    assert_eq!(reservation.bytes, 7);
    assert_eq!(
        reservation.state,
        cell::egress::grants::OperationState::Closed {
            outcome: Outcome::Uncertain
        }
    );
    assert!(
        client
            .post::<_, Response>(
                route::EGRESS_LOCAL,
                &Request {
                    handle,
                    action: Action::Check
                }
            )
            .await
            .is_err()
    );
    Ok(())
}
