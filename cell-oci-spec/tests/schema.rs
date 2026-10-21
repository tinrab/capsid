//! Offline checks against pinned OCI schemas.
#![allow(clippy::unwrap_used)]
#![cfg(any(feature = "image", feature = "runtime"))]
use serde_json::Value;
use std::{collections::BTreeMap, path::PathBuf};

struct LocalSchemas(BTreeMap<String, Value>);
impl jsonschema::Retrieve for LocalSchemas {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let key = uri.as_str().rsplit('/').next().unwrap_or("");
        self.0.get(key).cloned().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "schema reference is not in the pinned local bundle",
            )
            .into()
        })
    }
}
fn validate(group: &str, file: &str, value: &Value) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/spec")
        .join(group)
        .join("schema");
    let mut schemas: BTreeMap<String, Value> = BTreeMap::new();
    for entry in std::fs::read_dir(&root).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "json") {
            schemas.insert(
                path.file_name().unwrap().to_string_lossy().into_owned(),
                serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap(),
            );
        }
    }
    let corrections: Value =
        serde_json::from_str(include_str!("spec/schema-corrections.json")).unwrap();
    for correction in corrections
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["repository"] == group)
    {
        let document = schemas
            .get_mut(correction["file"].as_str().unwrap())
            .unwrap();
        let slot = document
            .pointer_mut(correction["pointer"].as_str().unwrap())
            .unwrap();
        assert_eq!(*slot, correction["before"]);
        *slot = correction["after"].clone();
    }
    let schema = schemas.get(file).unwrap().clone();
    let validator = jsonschema::options()
        .with_draft(jsonschema::Draft::Draft4)
        .with_base_uri(format!("https://cell.invalid/{group}/{file}"))
        .with_retriever(LocalSchemas(schemas))
        .build(&schema)
        .unwrap();
    let errors: Vec<_> = validator
        .iter_errors(value)
        .map(|error| error.to_string())
        .collect();
    assert!(errors.is_empty(), "{group}/{file}: {errors:#?}");
}
#[test]
fn emitted_documents_match_pinned_schemas_offline() {
    let cases: Value = serde_json::from_str(include_str!("wire-cases.json")).unwrap();
    #[cfg(feature = "image")]
    for (model, file) in [
        ("ImageManifest", "image-manifest-schema.json"),
        ("ImageIndex", "image-index-schema.json"),
        ("ImageConfiguration", "config-schema.json"),
        ("Descriptor", "content-descriptor.json"),
        ("OciLayout", "image-layout-schema.json"),
    ] {
        validate("image-spec", file, &cases["image"][model]);
    }
    #[cfg(feature = "runtime")]
    {
        validate(
            "runtime-spec",
            "config-schema.json",
            &cases["runtime"]["Spec"],
        );
        validate(
            "runtime-spec",
            "state-schema.json",
            &cases["runtime"]["State"],
        );
        validate(
            "runtime-spec",
            "features-schema.json",
            &cases["features"]["Features"],
        );
    }
}
