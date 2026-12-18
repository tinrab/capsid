use std::{fs, io::Write as _, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::{files, millis, units::MIB};
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Instance, Launch, RequestId, Resources, RunSpec, Runtime, Selector,
    dev::{LOCK, Lock, LockedImage, LockedNix, LockedPackage, Nix},
};
use capsid_nix::StorePath;
use serde::Serialize;
use tokio::time;

use crate::{
    dev::{Found, nix},
    image::steps::base_manifest,
    instance::{self, Change, create, exec, files::Files},
    output::Output,
};

// Nix 2.36.1 for x86_64-linux; the sandbox only evaluates names, so any
// release that reads flakes would do, but the lock's commit must not depend
// on which one ran.
const NIX_IMAGE: &str =
    "docker.io/nixos/nix@sha256:0d27df6117ca4a3d8cf24ff931746dcaa0f3a3f1da7daab07e5599df34b30a6a";

const NIXPKGS: &str = "github:NixOS/nixpkgs";

const SYSTEM: &str = "x86_64-linux";

// What the evaluation writes: the commit on the first line, then one store
// path per package.
const RESULT: &str = "/tmp/capsid-lock";

const IDLE: &str = "while :; do sleep 3600; done";

// Most of it is fetching nixpkgs the first time.
const EVALUATION_TIMEOUT: Duration = Duration::from_mins(20);

const SANDBOX_LIFETIME: Duration = Duration::from_mins(30);

const EVALUATION_VCPUS: u8 = 2;

const EVALUATION_MEMORY_MIB: u32 = 4096;

const EVALUATION_WRITABLE_MIB: u32 = 8192;

const MAX_RESULT_BYTES: u64 = MIB;

#[derive(Serialize)]
struct Locked {
    lock: String,

    manifest: String,

    commit: Option<String>,

    paths: usize,
}

// Pins the base image's manifest and, with packages, the nixpkgs commit, each
// package's store path, and their closure, then writes `capsid.lock`.
pub(crate) async fn lock(client: &Client, found: &Found, output: Output) -> Result<ExitCode> {
    let environment = &found.file.environment;
    output.progress(format_args!("lock: resolving {}", environment.image));
    let manifest = base_manifest(client, &environment.image, Runtime::Firecracker, output).await?;
    let nix = if environment.packages.is_empty() {
        None
    } else {
        let (commit, roots) =
            evaluate(client, &environment.nix, &environment.packages, output).await?;
        output.progress(format_args!(
            "lock: walking the closure of {} packages",
            roots.len()
        ));
        let paths = nix::closure(&environment.nix.caches, &roots).await?;
        let packages = environment
            .packages
            .iter()
            .zip(roots)
            .map(|(attribute, path)| LockedPackage {
                attribute: attribute.clone(),
                path,
            })
            .collect();
        Some(LockedNix {
            commit,
            packages,
            paths,
        })
    };

    let lock = Lock {
        file: found.file.pinned(),
        image: LockedImage {
            reference: environment.image.clone(),
            manifest: manifest.clone(),
        },
        nix,
    };
    let text = lock.write()?;
    let path = found.root.join(LOCK);
    files::atomic_write(&path, |file| file.write_all(text.as_bytes()))?;
    // A lock is committed with the repository, so it is as readable as the file.
    fs::set_permissions(&path, fs::metadata(&found.path)?.permissions())?;
    let locked = Locked {
        lock: path.display().to_string(),
        manifest: manifest.to_string(),
        commit: lock.nix.as_ref().map(|nix| nix.commit.clone()),
        paths: lock.nix.as_ref().map_or(0, |nix| nix.paths.len()),
    };
    output.show(&locked, |out| {
        writeln!(out, "{}: {}", locked.lock, locked.manifest)?;
        if let Some(commit) = &locked.commit {
            writeln!(out, "nixpkgs {commit}, {} store paths", locked.paths)?;
        }
        Ok(())
    })?;
    Ok(ExitCode::SUCCESS)
}

// Asks Nix, in a sandbox, for the commit `nix.nixpkgs` names and each
// package's store path at that commit. Nothing of the sandbox is kept but
// what it prints.
async fn evaluate(
    client: &Client,
    nix: &Nix,
    packages: &[String],
    output: Output,
) -> Result<(String, Vec<String>)> {
    output.progress(format_args!(
        "lock: evaluating {} packages at nixpkgs {}",
        packages.len(),
        nix.nixpkgs
    ));
    let mut launch = Launch::new(NIX_IMAGE.to_owned());
    launch.entrypoint = Some("/bin/sh".to_owned());
    launch.argv = vec!["-c".to_owned(), IDLE.to_owned()];
    launch.egress = EgressPolicy::Public;
    launch.lifetime_ms = Some(millis(SANDBOX_LIFETIME));
    launch.runtime = Runtime::Firecracker;
    launch.resources = Resources {
        vcpus: EVALUATION_VCPUS,
        memory_mib: EVALUATION_MEMORY_MIB,
        writable_mib: EVALUATION_WRITABLE_MIB,
        ..Resources::default()
    };
    let request = RequestId::new().to_string();
    let run = RunSpec {
        name: format!("nix-eval-{}", &request[..8]).parse()?,
        auto_remove: true,
        sleep_after_ms: None,
        launch,
    };
    let sandbox = create::start(client, run, output).await?;
    let evaluated = read_evaluation(client, &sandbox, nix, packages).await;
    let stopped = instance::change(
        client,
        sandbox.id,
        Change::Stop,
        RequestId::new(),
        None,
        output,
    )
    .await;
    let evaluated = evaluated?;
    stopped?;
    Ok(evaluated)
}

async fn read_evaluation(
    client: &Client,
    sandbox: &Instance,
    nix: &Nix,
    packages: &[String],
) -> Result<(String, Vec<String>)> {
    let argv = vec![
        "/bin/sh".to_owned(),
        "-ec".to_owned(),
        script(nix, packages),
    ];
    // no-slop-allow: no-discarded-error -- an elapsed timeout carries nothing but its timeout
    let code = time::timeout(EVALUATION_TIMEOUT, exec::streamed(client, sandbox, argv))
        .await
        .map_err(|_| {
            Error::timed_out(format!(
                "Nix took longer than {}s to evaluate the packages",
                EVALUATION_TIMEOUT.as_secs()
            ))
        })??;
    if code != ExitCode::SUCCESS {
        return Err(Error::invalid(
            "Nix could not evaluate the packages; its output is above",
        ));
    }

    let selector: Selector = sandbox.id.to_string().parse()?;
    let files = Files {
        client,
        target: selector,
        attempt: Some(sandbox.attempt),
    };
    let (bytes, end) = files.read(RESULT, 0, MAX_RESULT_BYTES).await?;
    if !end {
        return Err(Error::invalid("Nix printed more than the lock can hold"));
    }

    parse_evaluation(&String::from_utf8_lossy(&bytes), packages.len())
}

// The shell script that writes the commit and the paths to `RESULT`.
fn script(nix: &Nix, packages: &[String]) -> String {
    let mut lines =
        vec!["export NIX_CONFIG='experimental-features = nix-command flakes'".to_owned()];
    let impure = if nix.allow_unfree {
        lines.push("export NIXPKGS_ALLOW_UNFREE=1".to_owned());
        "--impure"
    } else {
        ""
    };
    let expression = quote(&format!(
        "(builtins.getFlake \"{NIXPKGS}/{}\").rev",
        nix.nixpkgs
    ));
    lines.push(format!(
        "commit=$(nix eval --raw --impure --expr {expression})"
    ));
    lines.push(format!("echo \"$commit\" > {RESULT}"));
    for package in packages {
        let attribute = quote(&format!(
            "{NIXPKGS}/$commit#legacyPackages.{SYSTEM}.{package}.outPath"
        ));
        // The commit is spliced in by the shell, outside the quotes.
        let attribute = attribute.replace("$commit", "'\"$commit\"'");
        lines.push(format!("nix eval --raw {impure} {attribute} >> {RESULT}"));
        lines.push(format!("echo >> {RESULT}"));
    }
    lines.join("\n")
}

// `value` in single quotes for the shell.
fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', r"'\''"))
}

fn parse_evaluation(text: &str, packages: usize) -> Result<(String, Vec<String>)> {
    let mut lines = text.lines();
    let commit = lines.next().unwrap_or_default().trim().to_owned();
    if commit.len() != 40 || !commit.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(Error::invalid(format!(
            "Nix gave {commit:?} for nixpkgs's commit"
        )));
    }

    let paths: Vec<String> = lines.map(|line| line.trim().to_owned()).collect();
    if paths.len() != packages {
        return Err(Error::invalid(format!(
            "Nix gave {} store paths for {packages} packages",
            paths.len()
        )));
    }

    for path in &paths {
        StorePath::parse(path)?;
    }
    Ok((commit, paths))
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_the_evaluation_names_a_commit_and_a_path_per_package() -> Result {
        let text = "b6018f87da91d3ae3ac1fd8a4b2b4fa2b4e4b3f1\n/nix/store/3a2xqh9m5pv5gjv0d1d4xl0x5n5w8q9a-blender-5.0.1\n/nix/store/0c9vyp8s4ywx1k6v0bx5i3nbh8mxs1qd-ffmpeg-8.0-bin\n";
        let (commit, paths) = parse_evaluation(text, 2)?;
        assert_eq!(commit, "b6018f87da91d3ae3ac1fd8a4b2b4fa2b4e4b3f1");
        assert_eq!(paths.len(), 2);
        assert!(parse_evaluation(text, 3).is_err());
        assert!(parse_evaluation("main\n", 0).is_err());
        Ok(())
    }

    #[test]
    fn test_the_script_quotes_attributes_and_splices_the_commit() {
        let nix = Nix {
            nixpkgs: "nixos-25.11".to_owned(),
            allow_unfree: true,
            caches: Vec::new(),
        };
        let script = script(&nix, &["python313Packages.numpy".to_owned()]);
        assert!(script.contains("NIXPKGS_ALLOW_UNFREE=1"));
        assert!(script.contains(
            "nix eval --raw --impure 'github:NixOS/nixpkgs/'\"$commit\"'#legacyPackages.x86_64-linux.python313Packages.numpy.outPath'"
        ));
        assert!(
            script
                .contains(r#"--expr '(builtins.getFlake "github:NixOS/nixpkgs/nixos-25.11").rev'"#)
        );
    }
}
