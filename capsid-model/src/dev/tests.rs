use capsid_core::{ErrorReport, testing::Result};

use super::*;

const FULL: &str = r#"
[environment]
name = "shop"
image = "docker.io/library/node:24-bookworm"
packages = ["blender", "python313Packages.numpy"]
variables = { NODE_ENV = "development" }

[environment.nix]
nixpkgs = "nixos-25.11"
caches = [{ url = "https://cuda.example", key = "cuda:AAAA" }]

[[environment.steps]]
run = "npm ci"
inputs = ["package.json", "package-lock.json"]

[sync]
exclude = ["node_modules/"]

[services.db]
image = "docker.io/library/postgres:17"
environment = { POSTGRES_PASSWORD = "dev" }
exposed_ports = [5432]

[dev]
forward = [5173]
"#;

fn parse(text: &str) -> Result<File> {
    Ok(File::parse(Path::new("capsid.toml"), text)?)
}

#[test]
fn test_a_file_parses_with_its_defaults_and_services_become_manifests() -> Result {
    let file = parse(FULL)?;
    assert_eq!(file.environment.name.as_str(), "shop");
    assert_eq!(
        file.environment.working_directory,
        DEFAULT_WORKING_DIRECTORY
    );
    assert_eq!(file.environment.steps[0].inputs.len(), 2);
    let db = file.service(&"db".parse()?)?;
    assert_eq!(db.template.name, "db");
    assert_eq!(db.template.launch.exposed_ports[0].get(), 5432);

    let minimal = parse("[environment]\nname = \"art\"\nimage = \"debian\"\n")?;
    assert_eq!(minimal.environment.nix.nixpkgs, DEFAULT_NIXPKGS);
    assert!(minimal.services.is_empty());
    Ok(())
}

#[test]
fn test_a_wrong_file_names_itself_and_what_is_wrong() -> Result {
    let unknown = "[environment]\nname = \"art\"\nimage = \"debian\"\ncolor = 1\n";
    let error = parse(unknown).err().ok_or("an unknown field must fail")?;
    let message = error.report().to_string();
    assert!(
        message.starts_with("capsid.toml is not valid: "),
        "{message}"
    );
    assert!(message.contains("line 4"), "{message}");

    let base = "[environment]\nname = \"art\"\nimage = \"debian\"\n";
    for (extra, expected) in [
        ("packages = [\"rm -rf\"]\n", "attribute path"),
        ("working_directory = \"/\"\n", "working_directory"),
        ("variables = { \"1X\" = \"y\" }\n", "variable"),
        ("\n[services.box]\nimage = \"x\"\n", "box"),
        ("\n[services.db]\nname = \"db\"\nimage = \"x\"\n", "`name`"),
        (
            "\n[services.db]\nimage = \"x\"\nreplicas = \"two\"\n",
            "services.db",
        ),
        ("\n[dev]\nforward = [0]\n", "nonzero"),
        (
            "\n[environment.nix]\ncaches = [{ url = \"ftp://x\", key = \"a:b\" }]\n",
            "http or https",
        ),
    ] {
        let error = parse(&format!("{base}{extra}"))
            .err()
            .ok_or_else(|| format!("{extra:?} must fail"))?;
        let message = error.report().to_string();
        assert!(message.contains(expected), "{extra:?}: {message}");
    }
    Ok(())
}

fn lock(file: &File) -> Lock {
    Lock {
        file: file.pinned(),
        image: LockedImage {
            reference: file.environment.image.clone(),
            manifest: ContentDigest::of(b"manifest"),
        },
        nix: Some(LockedNix {
            commit: "b6018f87da91d19d0ab4cf979885689b469cdd41".to_owned(),
            packages: vec![LockedPackage {
                attribute: "blender".to_owned(),
                path: "/nix/store/5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-blender-5.0.1".to_owned(),
            }],
            paths: vec![LockedPath {
                path: "/nix/store/5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-blender-5.0.1".to_owned(),
                nar_hash: "sha256:0000000000000000000000000000000000000000000000000000".to_owned(),
                nar_size: 1,
                references: Vec::new(),
                cache: "https://cache.nixos.org".to_owned(),
                url: "nar/x.nar.xz".to_owned(),
                compression: "xz".to_owned(),
            }],
        }),
    }
}

#[test]
fn test_the_lock_follows_what_the_file_pins_and_nothing_else() -> Result {
    let file = parse(FULL)?;
    let written = lock(&file);
    assert!(written.matches(&file));
    let read = Lock::parse(Path::new("capsid.lock"), &written.write()?)?;
    assert_eq!(read, written);

    let mut changed = file.clone();
    changed.environment.steps[0].run = "npm install".to_owned();
    changed.environment.variables.clear();
    changed.environment.vcpus = 16;
    changed.services.clear();
    changed.sync.exclude.clear();
    assert!(written.matches(&changed));

    let pinned: [fn(&mut File); 5] = [
        |file| file.environment.image = "docker.io/library/node:25".to_owned(),
        |file| file.environment.packages.push("ffmpeg".to_owned()),
        |file| file.environment.nix.nixpkgs = "nixos-unstable".to_owned(),
        |file| file.environment.nix.allow_unfree = true,
        |file| file.environment.nix.caches.clear(),
    ];
    for change in pinned {
        let mut changed = file.clone();
        change(&mut changed);
        assert!(!written.matches(&changed), "{:?}", changed.environment);
    }

    assert_eq!(
        written.path_prefix(),
        ["/nix/store/5a5yqpj3v6m5fgknz3bkfrph0d4wxl9i-blender-5.0.1/bin"]
    );
    let mut other = written.clone();
    if let Some(nix) = &mut other.nix {
        nix.paths[0].nar_hash = "sha256:2".to_owned();
    }
    assert_ne!(other.closure(), written.closure());
    Ok(())
}

#[test]
fn test_imports_and_secrets_parse_and_neither_may_collide() -> Result {
    let text = format!(
        "{FULL}import = [\"team/cache\"]\n\n[environment.secrets]\nAPI_KEY = \"api-key\"\n"
    );
    let file = parse(&text)?;
    assert_eq!(file.dev.import, vec!["team/cache".parse()?]);
    assert_eq!(
        file.environment.secrets["API_KEY"].secret.as_str(),
        "api-key"
    );

    for (from, to) in [
        (
            "import = [\"team/cache\"]",
            "import = [\"team/cache\", \"x/cache\"]",
        ),
        ("import = [\"team/cache\"]", "import = [\"team/db\"]"),
        ("API_KEY = ", "NODE_ENV = "),
    ] {
        assert!(parse(&text.replace(from, to)).is_err(), "{to}");
    }
    Ok(())
}

#[test]
fn test_the_box_and_services_sleep_unless_the_file_says_otherwise() -> Result {
    let sleeping = |text: &str| -> Result<Option<u64>> {
        let file = parse(text)?;
        let name = "db".parse()?;
        let mut spec = file.service(&name)?;
        if !file.stays_awake(&name) {
            file.dev.let_sleep(&mut spec)?;
        }
        Ok(spec.template.sleep_after_ms)
    };
    let with = |service: &str, dev: &str| {
        FULL.replace("exposed_ports = [5432]", service)
            .replace("forward = [5173]", dev)
    };
    assert_eq!(sleeping(FULL)?, Some(30 * MINUTE_MS));
    assert_eq!(sleeping(&with("", "sleep_after_ms = 60000"))?, Some(60_000));
    assert_eq!(sleeping(&with("", "sleep_after_ms = 0"))?, None);
    assert_eq!(sleeping(&with("sleep_after_ms = 0", ""))?, None);
    assert_eq!(
        sleeping(&with("sleep_after_ms = 120000", "sleep_after_ms = 0"))?,
        Some(120_000)
    );
    let reason = sleeping(&with("replicas = 2", "")).err();
    assert!(
        reason.is_some_and(|reason| reason.to_string().contains("one replica")),
        "a service with two replicas stays awake"
    );
    assert!(parse(&with("", "sleep_after_ms = 1000")).is_err());
    Ok(())
}

#[test]
fn test_the_box_and_services_have_the_standby_of_the_file_unless_they_say_otherwise() -> Result {
    let standby = |service: &str, dev: &str| -> Result<(Option<Standby>, Option<u64>)> {
        let text = FULL
            .replace("exposed_ports = [5432]", service)
            .replace("forward = [5173]", dev);
        let file = parse(&text)?;
        let mut spec = file.service(&"db".parse()?)?;
        file.dev.keep_standby(&mut spec)?;
        Ok((spec.template.standby, spec.template.standby_every_ms))
    };
    let always = "standby = \"always\"\nstandby_every_ms = 120000";
    assert_eq!(standby("", "")?, (None, None));
    assert_eq!(
        standby("", always)?,
        (Some(Standby::Always), Some(2 * MINUTE_MS))
    );
    assert_eq!(
        standby("standby = \"none\"", always)?,
        (Some(Standby::None), None)
    );
    assert_eq!(
        standby("standby = \"asleep\"", always)?,
        (Some(Standby::Asleep), None)
    );
    assert!(standby("replicas = 2", always).is_err());
    assert!(standby("", "standby_every_ms = 120000").is_err());
    Ok(())
}
