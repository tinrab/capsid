pub(crate) mod controller;
mod pending;

use std::path::Path;

use cell_model::{
    Instance, Validate,
    pool::{Claim, Counts, Member, Pool, Spec},
};
use serde::{Deserialize, Serialize};

pub(crate) use pending::Pending;

use crate::{error::Result, host, runs::RunIntent};

const MAX_DEFINITION_BYTES: u64 = 64 * 1024;

pub fn read_definition(path: &Path) -> Result<Spec> {
    let spec: Spec = host::read_toml(path, MAX_DEFINITION_BYTES)?;
    spec.validate()?;
    Ok(spec)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberInspection {
    pub member: Member,

    pub instance: Option<Instance>,

    pub run: Option<RunIntent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    pub pool: Pool,

    pub members: Vec<MemberInspection>,

    pub claims: Vec<Claim>,

    pub counts: Counts,

    pub over_limit: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_a_definition_reads_from_toml_with_defaults() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("pool.toml");
        std::fs::write(&path, "name = \"builders\"\ntemplate = \"base\"\n")?;
        let read = read_definition(&path)?;
        assert_eq!(read.name, "builders");
        assert_eq!(read.template, "base");
        assert_eq!(read.max_total, 2);
        std::fs::write(
            &path,
            "name = \"builders\"\ntemplate = \"base\"\nmax_total = 0\n",
        )?;
        assert!(read_definition(&path).is_err());
        Ok(())
    }
}
