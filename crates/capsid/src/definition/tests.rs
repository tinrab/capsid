use capsid_core::testing::Result;
use capsid_model::{durable::ClassSpec, workload::Spec};

use super::*;

#[test]
fn test_example_definitions_parse_and_validate() -> Result {
    let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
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
