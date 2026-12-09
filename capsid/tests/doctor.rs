mod testing;

use std::{
    env,
    path::Path,
    process::{self, Command},
    time::{self, SystemTime},
};

use serde_json::Value;

use capsid_core::testing::Result;

#[test]
fn test_missing_storage_fails_without_creating_the_directory() -> Result {
    let path = env::temp_dir().join(format!(
        "capsid-doctor-absent-{}-{}",
        process::id(),
        SystemTime::now()
            .duration_since(time::UNIX_EPOCH)?
            .as_nanos()
    ));
    let output = Command::new(env!("CARGO_BIN_EXE_capsid"))
        .args(["doctor", "--json", "--storage-path"])
        .arg(&path)
        .output()?;
    assert_eq!(output.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&output.stdout)?;
    let storage = report["checks"]
        .as_array()
        .ok_or("checks missing")?
        .iter()
        .find(|c| c["name"] == "storage")
        .ok_or("storage check missing")?;
    assert_eq!(storage["status"], "failed");
    assert!(
        storage["remedy"]
            .as_str()
            .is_some_and(|s| s.contains("--storage-path"))
    );
    assert!(!path.exists(), "doctor must not create storage directories");
    Ok(())
}

#[test]
fn test_missing_binaries_have_independent_actionable_failures() -> Result {
    let output = Command::new(env!("CARGO_BIN_EXE_capsid"))
        .args(["doctor", "--json"])
        .env("PATH", "")
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")))
        .output()?;
    assert_eq!(output.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["schema_version"], 1);
    for name in ["firecracker", "jailer", "mkfs.ext4"] {
        let check = report["checks"]
            .as_array()
            .ok_or("checks missing")?
            .iter()
            .find(|c| c["name"] == name)
            .ok_or("binary check missing")?;
        assert_eq!(check["status"], "failed");
        assert!(check["detail"].as_str().is_some_and(|s| s.contains("PATH")));
        assert!(check["remedy"].is_string());
    }
    Ok(())
}
