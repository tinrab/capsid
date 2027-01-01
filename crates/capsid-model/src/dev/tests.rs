use capsid_core::testing::Result;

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
