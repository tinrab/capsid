use std::{fs, path::Path};

use capsid_error::Result;
use capsid_model::Validate;
use serde::de::DeserializeOwned;

pub(crate) const MAX_DEFINITION_BYTES: u64 = 64 * 1024;

// Reads a workload, job-group, or pool definition from a TOML file.
pub(crate) fn read_definition<T>(path: &Path) -> Result<T>
where
    T: DeserializeOwned + Validate,
{
    let spec: T = capsid_host::read_toml(path, MAX_DEFINITION_BYTES)?;
    spec.validate()?;
    Ok(spec)
}

pub(crate) fn read_secret(path: &Path) -> Result<String> {
    let mut secret = fs::read_to_string(path)?;
    secret.truncate(secret.trim_end_matches(['\r', '\n']).len());
    Ok(secret)
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{
        durable::ClassSpec,
        pool,
        workload::{Kind, Spec},
    };

    use super::*;

    #[test]
    fn test_a_pool_definition_reads_from_toml_with_defaults() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("pool.toml");
        fs::write(&path, "name = \"builders\"\nimage = \"base\"\n")?;
        let read: pool::Spec = read_definition(&path)?;
        assert_eq!(read.name, "builders");
        assert_eq!(read.image, "base");
        assert_eq!(read.max_total, 2);
        fs::write(
            &path,
            "name = \"builders\"\nimage = \"base\"\nmax_total = 0\n",
        )?;
        assert!(read_definition::<pool::Spec>(&path).is_err());
        Ok(())
    }

    #[test]
    fn test_example_definitions_parse_and_validate() -> Result {
        let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples");
        let mut checked = 0;
        for directory in fs::read_dir(examples)? {
            let directory = directory?.path();
            for file in fs::read_dir(&directory)? {
                let path = file?.path();
                if path.extension().is_none_or(|extension| extension != "toml") {
                    continue;
                }

                // A manifest names its kind; a durable class file has none.
                let table: toml::Table = toml::from_str(&fs::read_to_string(&path)?)?;
                if table.contains_key("kind") {
                    read_definition::<Spec>(&path)?;
                } else {
                    read_definition::<ClassSpec>(&path)?;
                }
                checked += 1;
            }
        }
        assert!(checked >= 4);
        Ok(())
    }

    #[test]
    fn test_replica_counts_are_outside_template_equality_and_flat_parsing_remains_strict() -> Result
    {
        let first: Spec =
            serde_json::from_str(r#"{"name":"web","kind":"service","image":"app","replicas":3}"#)?;
        let second: Spec = toml::from_str("name='web'\nkind='service'\nimage='app'\nreplicas=0")?;
        assert_eq!(first.template, second.template);
        assert_ne!(first, second);
        first.validate()?;
        second.validate()?;
        for input in [
            r#"{"name":"web","kind":"service","image":"app","replicas":3,"unknown":true}"#,
            r#"{"name":"web","kind":"service","name":"other","image":"app"}"#,
            r#"{"name":"web","kind":"service","image":"app","replicas":3,"replicas":0}"#,
        ] {
            assert!(
                serde_json::from_str::<Spec>(input).is_err(),
                "accepted {input}"
            );
        }
        assert!(
            toml::from_str::<Spec>(
                "name='web'\nkind='service'\nimage='app'\nreplicas=3\nunknown=true"
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_manifests_ask_for_identity_tokens_and_certificates() -> Result {
        let spec: Spec = toml::from_str(
            "name='web'\nkind='service'\nimage='hello'\n[identity]\ncertificate=true\n[[identity.tokens]]\nname='aws'\naudience='sts.amazonaws.com'\nlifetime_seconds=600",
        )?;
        let identity = &spec.template.launch.identity;
        assert!(identity.certificate);
        assert_eq!(identity.tokens[0].name, "aws");
        assert_eq!(identity.tokens[0].lifetime_seconds, Some(600));
        spec.validate()?;
        let invalid: Spec = toml::from_str(
            "name='web'\nkind='service'\nimage='hello'\n[[identity.tokens]]\nname='Bad Name'\naudience='x'",
        )?;
        assert!(invalid.validate().is_err());
        Ok(())
    }

    #[test]
    fn test_manifests_bind_secrets_by_name() -> Result {
        let spec: Spec = toml::from_str(
            "name='web'\nkind='service'\nimage='hello'\n[secrets.environment]\nAPI_KEY='api-key:restart'\n[secrets.files]\n'tls.pem'='tls@2:SIGHUP'",
        )?;
        let secrets = &spec.template.launch.secrets;
        assert_eq!(secrets.environment["API_KEY"].secret, "api-key");
        assert_eq!(secrets.files["tls.pem"].to_string(), "tls@2:SIGHUP");
        spec.validate()?;
        let signalled: Spec = toml::from_str(
            "name='web'\nkind='service'\nimage='hello'\n[secrets.environment]\nAPI_KEY='api-key:SIGHUP'",
        )?;
        assert!(signalled.validate().is_err());
        Ok(())
    }

    #[test]
    fn test_definitions_normalize_defaults_quantities_and_port_spellings() -> Result {
        let first: Spec = toml::from_str(
            "name='web'\nkind='service'\nimage='hello'\npublished_ports=['8080:80']\n[resources]\nmemory_mib=1024",
        )?;
        let other: Spec = toml::from_str(
            "image='hello'\nkind='service'\nname='web'\nreplicas=1\nrestart='never'\negress='none'\npublished_ports=['127.0.0.1:8080:80/tcp']\n[resources]\nvcpus=1\nmemory_mib=1024\nwritable_mib=2048",
        )?;
        assert_eq!(first, other);
        Ok(())
    }

    #[test]
    fn test_unsupported_fields_policies_kinds_and_resource_values_fail_before_submission() -> Result
    {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("workload.toml");
        for suffix in [
            "replicas=257",
            "restart='always'",
            "unknown=true",
            "[resources]\ncpus=1",
            "[resources]\nmemory='512MiB'",
            "[resources]\nmemory_mib=32",
        ] {
            fs::write(
                &path,
                format!("name='web'\nkind='service'\nimage='hello'\n{suffix}"),
            )?;
            assert!(read_definition::<Spec>(&path).is_err(), "accepted {suffix}");
        }
        fs::write(&path, "name='web'\nkind='unsupported'\nimage='hello'")?;
        assert!(read_definition::<Spec>(&path).is_err());
        fs::write(
            &path,
            "name='batch'\nkind='job'\nimage='hello'\n[job]\nretry='on_failure'\nmax_attempts=3",
        )?;
        assert_eq!(read_definition::<Spec>(&path)?.template.kind, Kind::Job);
        Ok(())
    }
}
