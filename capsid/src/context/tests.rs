use std::thread;

use capsid_client::Server;
use capsid_core::{testing::Result, thread::JoinExt as _};
use capsid_model::NodeId;

use super::*;

#[test]
fn test_concurrent_context_writers_preserve_each_others_updates() -> Result {
    let root = tempfile::tempdir()?;
    thread::scope(|scope| -> Result<()> {
        let mut handles = Vec::new();
        for n in 0..12 {
            let directory = root.path();
            handles.push(scope.spawn(move || {
                change(directory, |config| {
                    config.contexts.insert(
                        format!("node{n}"),
                        Endpoint::Unix {
                            socket: format!("/tmp/node{n}.sock").into(),
                        },
                    );
                    Ok(())
                })
            }));
        }
        for handle in handles {
            handle.join_named("context writer")??;
        }
        Ok(())
    })?;
    assert_eq!(read(root.path())?.contexts.len(), 12);
    Ok(())
}

#[test]
fn test_a_sign_in_is_kept_as_the_active_context_and_replaced_by_the_next() -> Result {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir()?;
    let directory = root.path();
    let mut credentials = Credentials::new(
        "ca".into(),
        vec![Server {
            node: NodeId::new(),
            address: "192.0.2.10:7443".into(),
        }],
        Some("capsid_session_first".into()),
        None,
    );
    credentials.sign_in = Some(SignIn {
        provider: Some("corp".into()),
        project: Some("shop".into()),
    });
    keep_at(directory, "corp", &credentials)?;
    let config = read(directory)?;
    assert_eq!(config.active, "corp");
    let Some(Endpoint::Https { credentials: path }) = config.contexts.get("corp") else {
        unreachable!("the sign-in is an HTTPS context");
    };
    assert_eq!(fs::metadata(path)?.permissions().mode() & 0o777, 0o600);
    assert_eq!(Credentials::read(path)?, credentials);

    credentials.token = Some("capsid_session_second".into());
    keep_at(directory, "corp", &credentials)?;
    assert_eq!(
        Credentials::read(path)?.token.as_deref(),
        Some("capsid_session_second")
    );

    add(
        directory,
        "laptop".into(),
        Endpoint::Unix {
            socket: "/run/capsid/api.sock".into(),
        },
        None,
    )?;
    assert!(keep_at(directory, "laptop", &credentials).is_err());
    assert!(keep_at(directory, LOCAL, &credentials).is_err());
    Ok(())
}

#[test]
fn test_a_removed_context_leaves_no_file() -> Result {
    let root = tempfile::tempdir()?;
    let ssh = root.path().join(SSH);
    fs::create_dir(&ssh)?;
    let kept = ssh.join("team-b");
    fs::write(&kept, "")?;
    let mut files = vec![credentials_path(root.path(), "team")?];
    files.extend(["team", "team.pub", "team-cert.pub"].map(|name| ssh.join(name)));
    for file in &files {
        fs::write(file, "")?;
    }

    forget(root.path(), "team")?;
    assert!(files.iter().all(|file| !file.exists()));
    assert!(kept.exists());
    Ok(())
}

#[test]
fn test_malformed_configuration_never_becomes_an_empty_local_default() -> Result {
    let root = tempfile::tempdir()?;
    fs::write(root.path().join("contexts.json"), "{}")?;
    assert!(read(root.path()).is_err());
    let config = Config {
        active: "missing".into(),
        ..Config::default()
    };
    fs::write(
        root.path().join("contexts.json"),
        serde_json::to_vec(&config)?,
    )?;
    assert!(read(root.path()).is_err());
    Ok(())
}

#[test]
fn test_a_credentials_context_keeps_a_private_copy() -> Result {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir()?;
    let source = root.path().join("team.json");
    let credentials = Credentials::new(
        "certificate".into(),
        vec![Server {
            node: NodeId::new(),
            address: "192.0.2.10:7443".into(),
        }],
        Some("capsid_secret".into()),
        Some("team-a".into()),
    );
    credentials.write(&source)?;
    let directory = root.path().join("config");
    let endpoint = keep_credentials(&directory, "team", &source)?;
    add(&directory, "team".into(), endpoint.clone(), None)?;
    let Endpoint::Https { credentials: kept } = &endpoint else {
        return Err(Error::internal("expected a credentials endpoint").into());
    };
    assert_eq!(Credentials::read(kept)?, credentials);
    assert_eq!(fs::metadata(kept)?.permissions().mode() & 0o777, 0o600);
    assert_eq!(lookup(&read(&directory)?, "team")?, endpoint);
    // The same file again is accepted; different credentials are not.
    keep_credentials(&directory, "team", &source)?;
    let other = root.path().join("other.json");
    Credentials::new(
        "certificate".into(),
        credentials.servers.clone(),
        Some("capsid_other".into()),
        None,
    )
    .write(&other)?;
    assert!(keep_credentials(&directory, "team", &other).is_err());
    Ok(())
}

#[test]
fn test_a_context_keeps_the_project_its_requests_default_to() -> Result {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("config");
    let endpoint = Endpoint::Unix {
        socket: root.path().join("api.sock"),
    };
    add(
        &directory,
        "ci".into(),
        endpoint.clone(),
        Some("builds".into()),
    )?;
    add(
        &directory,
        "ci".into(),
        endpoint.clone(),
        Some("builds".into()),
    )?;
    assert!(
        add(
            &directory,
            "ci".into(),
            endpoint.clone(),
            Some("other".into())
        )
        .is_err()
    );
    let config = read(&directory)?;
    assert_eq!(
        config.projects.get("ci").map(String::as_str),
        Some("builds")
    );
    change(&directory, |config| {
        config.contexts.remove("ci");
        config.projects.remove("ci");
        Ok(())
    })?;
    assert!(read(&directory)?.projects.is_empty());
    Ok(())
}
