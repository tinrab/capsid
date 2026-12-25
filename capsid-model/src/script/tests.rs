use capsid_core::testing::Result;

use super::*;

fn spec() -> Result<Spec> {
    Ok(serde_json::from_value(serde_json::json!({
        "name": "hello",
        "main": "index.js",
        "vars": {"GREETING": "hi"},
        "crons": ["*/5 * * * *"],
    }))?)
}

fn module(name: &str, source: &str) -> Module {
    Module {
        name: name.to_owned(),
        kind: ModuleKind::of(name).unwrap_or(ModuleKind::Text),
        source: source.to_owned(),
    }
}

#[test]
fn test_modules_are_digested_the_same_in_any_order() -> Result {
    let spec = spec()?;
    let modules = vec![
        module("lib/util.js", "export const x = 1;"),
        module("index.js", "export default {}"),
    ];
    let sorted = canonical_modules(&spec, modules.clone())?;
    let reversed = canonical_modules(&spec, modules.into_iter().rev().collect())?;
    assert_eq!(
        version_digest(&spec, &sorted)?,
        version_digest(&spec, &reversed)?
    );
    Ok(())
}
