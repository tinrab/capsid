mod testing;

use std::{
    fs,
    io::{self, Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixListener},
    path::PathBuf,
    process::{self, Command, Output, Stdio},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use capsid_core::{testing::Result, thread::JoinExt as _};

fn execute(command: &mut Command) -> io::Result<Output> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?
        .wait_with_output()
}

const HEALTH: &[u8] = br#"{"api_version":1,"mode":"diagnostic_unjailed","keyring_sealed":false,"limits":{"workloads":4096,"replicas":256,"pool_members":256,"pool_wait_ms":20000,"function_sandboxes":256,"unfinished_calls":100000,"group_concurrency":256,"instances_per_worker":1024,"published_ports":16,"connections_per_replica":128,"attempt_history":16}}"#;

// A user service with a mock systemctl that reports it loaded and running as
// the test process.
struct Service {
    root: tempfile::TempDir,
    socket: PathBuf,
}

impl Service {
    fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let socket = root.path().join("api.sock");
        let mock_bin = root.path().join("mock-bin");
        fs::create_dir(&mock_bin)?;
        let script = mock_bin.join("systemctl");
        fs::write(
            &script,
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$CAPSID_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n *LoadState*) printf 'loaded\\n';;\n *--value*) printf 'active\\n';;\n *) printf 'ActiveState=active\\nMainPID=%s\\n' \"$CAPSID_TEST_MAIN_PID\";;\nesac\n",
        )?;
        fs::set_permissions(script, fs::Permissions::from_mode(0o755))?;
        Ok(Self { root, socket })
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_capsid"));
        command
            .env("CAPSID_CONFIG_DIR", self.root.path().join("client"))
            .env("PATH", self.root.path().join("mock-bin"))
            .env("CAPSID_TEST_MAIN_PID", process::id().to_string())
            .env(
                "CAPSID_TEST_SYSTEMCTL_LOG",
                self.root.path().join("systemctl.log"),
            );
        command
    }

    fn run(&self, args: &[&str]) -> Result<Output> {
        Ok(execute(self.command().args(args))?)
    }

    fn up(&self) -> Command {
        let mut command = self.command();
        command.arg("--socket").arg(&self.socket).args([
            "up",
            "--user",
            "--unit",
            "example.service",
        ]);
        command
    }

    fn health(
        &self,
        body: &'static [u8],
        connections: usize,
    ) -> Result<JoinHandle<io::Result<()>>> {
        let listener = UnixListener::bind(&self.socket)?;
        listener.set_nonblocking(true)?;
        Ok(thread::spawn(move || -> io::Result<()> {
            let deadline = Instant::now() + Duration::from_secs(5);
            for _ in 0..connections {
                let (mut stream, _) = loop {
                    match listener.accept() {
                        Ok(connection) => break connection,
                        Err(error)
                            if error.kind() == io::ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(error) => return Err(error),
                    }
                };
                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    if request.len() >= 4096 {
                        return Err(io::Error::other("test HTTP headers exceed 4 KiB"));
                    }
                    let mut byte = [0];
                    match stream.read_exact(&mut byte) {
                        Ok(()) => request.push(byte[0]),
                        Err(error)
                            if error.kind() == io::ErrorKind::UnexpectedEof
                                && request.is_empty() =>
                        {
                            return Ok(());
                        }
                        Err(error) => return Err(error),
                    }
                }
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )?;
                stream.write_all(body)?;
            }
            Ok(())
        }))
    }
}

#[test]
fn test_up_uses_the_selected_service_and_ignores_active_remote_context() -> Result {
    let service = Service::create()?;
    assert!(
        service
            .run(&[
                "context",
                "add",
                "remote",
                "--endpoint",
                "ssh://unreachable.example"
            ])?
            .status
            .success()
    );
    assert!(service.run(&["context", "use", "remote"])?.status.success());
    let server = service.health(HEALTH, 2)?;
    let output = execute(&mut service.up())?;
    server.join_named("health server")??;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let calls = fs::read_to_string(service.root.path().join("systemctl.log"))?;
    assert!(
        calls
            .lines()
            .all(|line| line.starts_with("--user ") && line.ends_with("example.service"))
    );
    assert!(!calls.contains("reset-failed") && !calls.contains("start --"));
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(service.socket.to_string_lossy().as_ref())
    );
    Ok(())
}

#[test]
fn test_up_rejects_a_socket_owned_by_a_different_process() -> Result {
    let service = Service::create()?;
    let server = service.health(HEALTH, 1)?;
    let output = execute(service.up().env("CAPSID_TEST_MAIN_PID", "1"))?;
    server.join_named("health server")??;
    // permission_denied
    assert_eq!(output.status.code(), Some(9));
    assert!(String::from_utf8_lossy(&output.stderr).contains("not selected service process"));
    let calls = fs::read_to_string(service.root.path().join("systemctl.log"))?;
    assert!(!calls.contains("reset-failed") && !calls.contains("start --"));
    Ok(())
}

#[test]
fn test_up_rejects_an_unsupported_health_api_version() -> Result {
    let service = Service::create()?;
    let server = service.health(br#"{"api_version":99,"mode":"diagnostic_unjailed","keyring_sealed":false,"limits":{"workloads":4096,"replicas":256,"pool_members":256,"pool_wait_ms":20000,"function_sandboxes":256,"unfinished_calls":100000,"group_concurrency":256,"instances_per_worker":1024,"published_ports":16,"connections_per_replica":128,"attempt_history":16}}"#, 1)?;
    let output = execute(&mut service.up())?;
    server.join_named("health server")??;
    // unsupported
    assert_eq!(output.status.code(), Some(11));
    assert!(String::from_utf8_lossy(&output.stderr).contains("unsupported Capsid API version 99"));
    Ok(())
}
