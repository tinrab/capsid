use std::path::Path;

use super::Spec;
use crate::{error::Result, host};

const MAX_DEFINITION_BYTES: u64 = 64 * 1024;

impl Spec {
    pub fn read(path: &Path) -> Result<Self> {
        let spec: Self = host::read_toml(path, MAX_DEFINITION_BYTES)?;
        spec.validate()?;
        Ok(spec)
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error as StdError, fs};

    use super::*;
    use crate::workload::Kind;

    #[test]
    fn test_example_definitions_parse_and_validate() -> Result<(), Box<dyn StdError>> {
        let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples");
        let mut checked = 0;
        for directory in fs::read_dir(examples)? {
            for file in fs::read_dir(directory?.path())? {
                let path = file?.path();
                if path
                    .extension()
                    .is_some_and(|extension| extension == "toml")
                {
                    Spec::read(&path)?;
                    checked += 1;
                }
            }
        }
        assert!(checked >= 4);
        Ok(())
    }

    #[test]
    fn test_replica_counts_are_outside_template_equality_and_flat_parsing_remains_strict()
    -> Result<(), Box<dyn StdError>> {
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
    fn test_definitions_normalize_defaults_quantities_and_port_spellings()
    -> Result<(), Box<dyn StdError>> {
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
    fn test_unsupported_fields_policies_kinds_and_resource_values_fail_before_submission()
    -> Result<(), Box<dyn StdError>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("workload.toml");
        for suffix in [
            "replicas=17",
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
            assert!(Spec::read(&path).is_err(), "accepted {suffix}");
        }
        fs::write(&path, "name='web'\nkind='unsupported'\nimage='hello'")?;
        assert!(Spec::read(&path).is_err());
        fs::write(
            &path,
            "name='batch'\nkind='job'\nimage='hello'\n[job]\nretry='on_failure'\nmax_attempts=3",
        )?;
        assert_eq!(Spec::read(&path)?.template.kind, Kind::Job);
        Ok(())
    }
}
