use std::{
    error::Error,
    fs,
    io::{Read, Write},
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::UnixListener,
    },
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    sync::Mutex,
};

// A fork can retain another test's writable executable descriptor until exec.
// Serialize fixture publication with spawn's exec handshake. Children still run concurrently.
static EXECUTABLE_PUBLICATION: Mutex<()> = Mutex::new(());

fn spawn(command: &mut Command) -> std::io::Result<Child> {
    let _guard = EXECUTABLE_PUBLICATION
        .lock()
        .map_err(|_| std::io::Error::other("fixture publication lock poisoned"))?;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
}

fn execute(command: &mut Command) -> std::io::Result<Output> {
    spawn(command)?.wait_with_output()
}

struct Installed {
    root: tempfile::TempDir,
    cell: PathBuf,
    socket: PathBuf,
}

impl Installed {
    fn create() -> Result<Self, Box<dyn Error>> {
        let _guard = EXECUTABLE_PUBLICATION
            .lock()
            .map_err(|_| std::io::Error::other("fixture publication lock poisoned"))?;
        let root = tempfile::tempdir()?;
        let bin = root
            .path()
            .join("releases")
            .join("a".repeat(64))
            .join("bin");
        fs::create_dir_all(&bin)?;
        let cell = bin.join("cell");
        let source = PathBuf::from(env!("CARGO_BIN_EXE_cell"));
        fs::copy(&source, &cell)?;
        let socket = root.path().join("api.sock");
        fs::write(
            root.path().join("installation.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema_version":1,
                "release":"a".repeat(64),
                "config":{"user":true,"unit":"example.service","state_dir":root.path(),"socket":socket,"diagnostic_unjailed":true,"runtime":true}
            }))?,
        )?;
        let mock_bin = root.path().join("mock-bin");
        fs::create_dir(&mock_bin)?;
        let script = mock_bin.join("systemctl");
        fs::write(
            &script,
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$CELL_TEST_SYSTEMCTL_LOG\"\ncase \"$*\" in\n *LoadState*) printf 'loaded\\n';;\n *--value*) printf 'active\\n';;\n *) printf 'ActiveState=active\\nMainPID=%s\\n' \"$CELL_TEST_MAIN_PID\";;\nesac\n",
        )?;
        fs::set_permissions(script, fs::Permissions::from_mode(0o755))?;
        Ok(Self { root, cell, socket })
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.cell);
        command
            .env("CELL_CONFIG_DIR", self.root.path().join("client"))
            .env("PATH", self.root.path().join("mock-bin"))
            .env("CELL_TEST_MAIN_PID", std::process::id().to_string())
            .env(
                "CELL_TEST_SYSTEMCTL_LOG",
                self.root.path().join("systemctl.log"),
            );
        command
    }

    fn run(&self, args: &[&str]) -> Result<Output, Box<dyn Error>> {
        Ok(execute(self.command().args(args))?)
    }

    fn health(
        &self,
        body: &'static [u8],
        connections: usize,
    ) -> Result<std::thread::JoinHandle<std::io::Result<()>>, Box<dyn Error>> {
        let listener = UnixListener::bind(&self.socket)?;
        listener.set_nonblocking(true)?;
        Ok(std::thread::spawn(move || -> std::io::Result<()> {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            for _ in 0..connections {
                let (mut stream, _) = loop {
                    match listener.accept() {
                        Ok(connection) => break connection,
                        Err(error)
                            if error.kind() == std::io::ErrorKind::WouldBlock
                                && std::time::Instant::now() < deadline =>
                        {
                            std::thread::sleep(std::time::Duration::from_millis(10));
                        }
                        Err(error) => return Err(error),
                    }
                };
                stream.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    if request.len() >= 4096 {
                        return Err(std::io::Error::other("test HTTP headers exceed 4 KiB"));
                    }
                    let mut byte = [0];
                    match stream.read_exact(&mut byte) {
                        Ok(()) => request.push(byte[0]),
                        Err(error)
                            if error.kind() == std::io::ErrorKind::UnexpectedEof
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
fn test_installed_local_context_discovers_its_socket() -> Result<(), Box<dyn Error>> {
    let installed = Installed::create()?;
    let output = installed.run(&["context", "inspect", "local"])?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(
        value["endpoint"]["socket"],
        installed.socket.to_string_lossy().as_ref()
    );
    Ok(())
}

#[test]
fn test_up_uses_installed_service_and_ignores_active_remote_context() -> Result<(), Box<dyn Error>>
{
    let installed = Installed::create()?;
    assert!(
        installed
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
    assert!(
        installed
            .run(&["context", "use", "remote"])?
            .status
            .success()
    );
    let server = installed.health(br#"{"api_version":1,"mode":"diagnostic_unjailed","managed_secret_key_configured":false,"max_published_ports":16,"max_routed_targets":16,"historical_attempt_capacity":16}"#, 2)?;
    let output = installed.run(&["up"])?;
    server.join().map_err(|_| "health server panicked")??;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let calls = fs::read_to_string(installed.root.path().join("systemctl.log"))?;
    assert!(
        calls
            .lines()
            .all(|line| line.starts_with("--user ") && line.ends_with("example.service"))
    );
    assert!(!calls.contains("reset-failed") && !calls.contains("start --"));
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .contains(installed.socket.to_string_lossy().as_ref())
    );
    Ok(())
}

#[test]
fn test_changing_service_requires_an_explicit_socket() -> Result<(), Box<dyn Error>> {
    let installed = Installed::create()?;
    let output = installed.run(&["up", "--unit", "another.service"])?;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("pass --socket"));
    assert!(!installed.root.path().join("systemctl.log").exists());
    Ok(())
}

#[test]
fn test_linked_receipt_is_rejected_instead_of_switching_targets() -> Result<(), Box<dyn Error>> {
    let installed = Installed::create()?;
    let receipt = installed.root.path().join("installation.json");
    fs::rename(&receipt, installed.root.path().join("other.json"))?;
    symlink("other.json", &receipt)?;
    let output = installed.run(&["context", "inspect", "local"])?;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("installation.json"));
    Ok(())
}

#[test]
fn test_uninstalled_up_explains_how_to_install() -> Result<(), Box<dyn Error>> {
    let output = execute(Command::new(env!("CARGO_BIN_EXE_cell")).arg("up"))?;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("--user --diagnostic-unjailed"));
    Ok(())
}

#[test]
fn test_up_rejects_a_socket_owned_by_a_different_process() -> Result<(), Box<dyn Error>> {
    let installed = Installed::create()?;
    let server = installed.health(br#"{"api_version":1,"mode":"diagnostic_unjailed","managed_secret_key_configured":false,"max_published_ports":16,"max_routed_targets":16,"historical_attempt_capacity":16}"#, 1)?;
    let output = execute(installed.command().arg("up").env("CELL_TEST_MAIN_PID", "1"))?;
    server.join().map_err(|_| "health server panicked")??;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("not selected service process"));
    let calls = fs::read_to_string(installed.root.path().join("systemctl.log"))?;
    assert!(!calls.contains("reset-failed") && !calls.contains("start --"));
    Ok(())
}

#[test]
fn test_up_rejects_an_unsupported_health_api_version() -> Result<(), Box<dyn Error>> {
    let installed = Installed::create()?;
    let server = installed.health(br#"{"api_version":99,"mode":"diagnostic_unjailed","managed_secret_key_configured":false,"max_published_ports":16,"max_routed_targets":16,"historical_attempt_capacity":16}"#, 1)?;
    let output = installed.run(&["up"])?;
    server.join().map_err(|_| "health server panicked")??;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("unsupported Cell API version 99"));
    Ok(())
}

#[test]
fn test_up_rejects_a_mode_that_differs_from_its_installation() -> Result<(), Box<dyn Error>> {
    let installed = Installed::create()?;
    let server = installed.health(br#"{"api_version":1,"mode":"jailed","managed_secret_key_configured":false,"max_published_ports":16,"max_routed_targets":16,"historical_attempt_capacity":16}"#, 1)?;
    let output = installed.run(&["up"])?;
    server.join().map_err(|_| "health server panicked")??;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("execution mode different"));
    Ok(())
}

#[test]
fn test_fifo_receipt_is_rejected_without_waiting_for_a_writer() -> Result<(), Box<dyn Error>> {
    let installed = Installed::create()?;
    let receipt = installed.root.path().join("installation.json");
    fs::remove_file(&receipt)?;
    rustix::fs::mkfifoat(
        rustix::fs::CWD,
        &receipt,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
    )?;
    let mut child = spawn(installed.command().args(["context", "inspect", "local"]))?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while child.try_wait()?.is_none() {
        if std::time::Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            return Err("CLI blocked on a FIFO installation receipt".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let output = child.wait_with_output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("expected a regular file"));
    Ok(())
}
