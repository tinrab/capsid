#![allow(clippy::unwrap_used)]
#[cfg(feature = "image")]
use capsid_oci_spec::Validate;
#[cfg(any(feature = "image", feature = "distribution"))]
use capsid_oci_spec::json;
use capsid_oci_spec::{DescriptorSize, Digest, DigestAlgorithm};
use serde_json::Value;
#[cfg(any(feature = "image", feature = "distribution"))]
use serde_json::json;
use sha2::{Digest as _, Sha256};

#[test]
fn test_checked_digest_and_size_boundaries() {
    for (algorithm, length) in [("sha256", 64), ("sha384", 96), ("sha512", 128)] {
        let text = format!("{algorithm}:{}", "a".repeat(length));
        let digest: Digest = text.parse().unwrap();
        assert_eq!(digest.to_string(), text);
        assert_eq!(serde_json::to_value(&digest).unwrap(), text);
        assert!(
            format!("{algorithm}:{}", "A".repeat(length))
                .parse::<Digest>()
                .is_err()
        );
        assert!(
            format!("{algorithm}:{}", "a".repeat(length - 1))
                .parse::<Digest>()
                .is_err()
        );
    }
    let extension: Digest = "sha256+b64u:ABcd_=-".parse().unwrap();
    assert_eq!(extension.algorithm(), DigestAlgorithm::Other("sha256+b64u"));
    for value in [
        "",
        "sha256",
        ":abc",
        "a..b:abc",
        "A:abc",
        "a:",
        "a:abc:def",
        "a:b/c",
        "a:😺",
    ] {
        assert!(value.parse::<Digest>().is_err(), "{value}");
    }
    assert_eq!(DescriptorSize::try_from(0).unwrap().get(), 0);
    assert_eq!(
        DescriptorSize::try_from(i64::MAX.unsigned_abs())
            .unwrap()
            .get(),
        i64::MAX.unsigned_abs()
    );
    assert!(DescriptorSize::try_from(i64::MAX.unsigned_abs() + 1).is_err());
    assert!(serde_json::from_str::<DescriptorSize>("-1").is_err());
}

#[test]
fn test_pinned_specification_sources_have_not_changed() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/spec");
    let sources: Value =
        serde_json::from_slice(&std::fs::read(root.join("sources.json")).unwrap()).unwrap();
    for (repository, source) in sources.as_object().unwrap() {
        for (file, expected) in source["files"].as_object().unwrap() {
            let bytes = std::fs::read(root.join(repository).join(file)).unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(bytes)),
                expected.as_str().unwrap(),
                "{repository}/{file}"
            );
        }
    }
}

#[test]
fn test_every_schema_object_has_a_model_field_coverage_test() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/spec");
    let rows: Value = serde_json::from_str(include_str!("spec/schema-coverage.json")).unwrap();
    let tests = include_str!("generated_wire.rs");
    assert_eq!(rows.as_array().unwrap().len(), 10);
    for row in rows.as_array().unwrap() {
        let schema: Value = serde_json::from_slice(
            &std::fs::read(root.join(row["schema"].as_str().unwrap())).unwrap(),
        )
        .unwrap();
        let object = schema.pointer(row["pointer"].as_str().unwrap()).unwrap();
        let mut fields: Vec<_> = object["properties"]
            .as_object()
            .unwrap()
            .keys()
            .map(|key| Value::String(key.clone()))
            .collect();
        fields.sort_by(|left, right| left.as_str().cmp(&right.as_str()));
        assert_eq!(Value::Array(fields), row["fields"]);
        assert!(tests.contains(&format!("fn {}(", row["test"].as_str().unwrap())));
    }
}

#[test]
fn test_arbitrary_digest_input_never_panics_and_successes_round_trip() {
    fn property(value: String) -> bool {
        match value.parse::<Digest>() {
            Ok(parsed) => {
                parsed.to_string() == value
                    && serde_json::from_value::<Digest>(serde_json::to_value(&parsed).unwrap())
                        .unwrap()
                        == parsed
            }
            Err(_) => true,
        }
    }
    quickcheck::QuickCheck::new()
        .tests(2000)
        .quickcheck(property as fn(String) -> bool);
}

#[cfg(feature = "image")]
mod images {
    use capsid_oci_spec::image::*;

    use super::*;

    #[test]
    fn test_dotted_fields_extensions_and_duplicate_keys() {
        let platform:Platform=json::from_slice(br#"{"architecture":"amd64","os":"linux","os.features":["required"],"os.version":"6","x-extra":{"keep":true}}"#).unwrap();
        assert_eq!(
            platform.os_features.as_deref(),
            Some(["required".to_owned()].as_slice())
        );
        let encoded: Value = serde_json::from_slice(&json::to_vec(&platform).unwrap()).unwrap();
        assert_eq!(encoded["os.features"], json!(["required"]));
        assert_eq!(encoded["os.version"], "6");
        assert_eq!(encoded["x-extra"], json!({"keep":true}));
        let underscore: Platform = json::from_slice(
            br#"{"architecture":"amd64","os":"linux","os_features":["required"],"os_version":"6"}"#,
        )
        .unwrap();
        assert!(underscore.os_features.is_none());
        assert_eq!(underscore.extensions["os_features"], json!(["required"]));
        assert!(
            json::from_slice::<Platform>(
                br#"{"architecture":"amd64","os":"linux","os":"windows"}"#
            )
            .is_err()
        );
        assert!(
            json::from_slice::<Platform>(br#"{"architecture":"amd64","os":"linux"} true"#).is_err()
        );
        let mut changed = Platform::new(Os::Linux, Arch::Amd64);
        changed.extensions.insert("os".into(), json!("windows"));
        assert!(json::to_vec(&changed).is_err());
    }

    #[test]
    fn test_formats_media_types_and_required_fields() {
        assert_eq!(
            MediaType::Descriptor.to_string(),
            "application/vnd.oci.descriptor.v1+json"
        );
        assert_eq!(
            MediaType::LayoutHeader.to_string(),
            "application/vnd.oci.layout.header.v1+json"
        );
        assert_eq!(
            serde_json::to_value(OciLayout::new()).unwrap(),
            json!({"imageLayoutVersion":"1.0.0"})
        );
        assert!(json::from_slice::<ImageIndex>(br#"{"schemaVersion":1,"manifests":[]}"#).is_err());
        assert!(
            json::from_slice::<ImageConfiguration>(
                br#"{"os":"linux","rootfs":{"type":"layers","diff_ids":[]}}"#
            )
            .is_err()
        );
        assert!(json::from_slice::<RootFs>(br#"{"type":"other","diff_ids":[]}"#).is_err());
        assert!(json::from_slice::<RootFs>(br#"{"type":"layers","diff_ids":["bad"]}"#).is_err());
        assert_eq!(
            "application/x-future".parse::<MediaType>().unwrap(),
            MediaType::Other("application/x-future".into())
        );
        assert!("not a type".parse::<MediaType>().is_err());
        assert_eq!(
            "application/vnd.docker.distribution.manifest.v2+json"
                .parse::<MediaType>()
                .unwrap(),
            MediaType::DockerManifest
        );
        assert_eq!("armbe".parse::<Arch>().unwrap(), Arch::ArmBe);
        let descriptor = Descriptor::new(
            MediaType::ImageManifest,
            format!("sha256:{}", "a".repeat(64)).parse().unwrap(),
            DescriptorSize::try_from(0).unwrap(),
        );
        for uri in [
            "/relative",
            "https://example.invalid/{bad}",
            "https://example.invalid/%zz",
            "https://example.invalid/\\bad",
        ] {
            let mut invalid = descriptor.clone();
            invalid.urls = Some(vec![uri.into()]);
            assert!(invalid.validate().is_err(), "{uri}");
        }
    }

    #[test]
    fn test_inherited_image_fixtures_decode_without_network() {
        let _: ImageManifest =
            json::from_slice(include_bytes!("fixtures/upstream/manifest.json")).unwrap();
        let _: ImageIndex =
            json::from_slice(include_bytes!("fixtures/upstream/index.json")).unwrap();
        let _: ImageConfiguration =
            json::from_slice(include_bytes!("fixtures/upstream/config.json")).unwrap();
    }

    #[test]
    fn test_errors_locate_fields_and_leave_original_bytes_untouched() {
        let bytes=br#" {"schemaVersion":2,"manifests":[{"mediaType":"application/test","digest":"bad","size":0}]} "#;
        let before = Sha256::digest(bytes);
        let error = json::from_slice::<ImageIndex>(bytes).unwrap_err();
        let capsid_oci_spec::Error::Decode { path, source } = error else {
            panic!("expected decode error")
        };
        assert!(path.contains("digest"));
        assert!(source.column() > 0);
        assert_eq!(before, Sha256::digest(bytes));
    }
}

#[cfg(feature = "distribution")]
mod distribution {
    use capsid_oci_spec::distribution::*;

    use super::*;

    #[test]
    fn test_reference_constructors_serde_and_parser_agree() {
        for value in [
            "alpine",
            "team/app:v1",
            "localhost:5000/team/app",
            "registry.example:5000/repo:tag",
            "[2001:db8::1]:5000/repo:tag",
        ] {
            let reference: Reference = value.parse().unwrap();
            assert_eq!(reference.to_string(), value);
            assert_eq!(
                serde_json::from_value::<Reference>(json!(value)).unwrap(),
                reference
            );
            assert_eq!(
                Reference::from_parts(
                    reference.registry().cloned(),
                    reference.repository().clone(),
                    reference.selector().clone()
                ),
                reference
            );
        }
        assert!("alpine".parse::<Reference>().unwrap().registry().is_none());
        assert!(matches!(
            "alpine".parse::<Reference>().unwrap().selector(),
            Selector::Unspecified
        ));
        for value in [
            "repo:é",
            "repo:日",
            "repo:",
            "Uppercase/Repo",
            "repo___name",
            "a..b",
            "/repo",
            "a/",
            "https://registry/repo",
            "user:secret@registry/repo",
            "registry:bad/repo",
            "[not-ip]:5000/repo",
        ] {
            assert!(value.parse::<Reference>().is_err(), "{value}");
        }
        for digest in [format!("sha256:{}", "A".repeat(64)), "sha256:bad".into()] {
            assert!(format!("repo@{digest}").parse::<Reference>().is_err());
        }
        let value = format!("repo:tag@sha256:{}", "a".repeat(64));
        assert_eq!(value.parse::<Reference>().unwrap().to_string(), value);
        assert!(
            serde_json::from_value::<Reference>(
                json!({"registry":"bad://host","repository":"UPPER","tag":"has space"})
            )
            .is_err()
        );
        assert!("a".repeat(128).parse::<Tag>().is_ok());
        assert!("a".repeat(129).parse::<Tag>().is_err());
    }

    #[test]
    fn test_registry_responses_preserve_json_details_and_future_codes() {
        let response: ErrorResponse =
            json::from_slice(br#"{"errors":[{"code":"FUTURE_ERROR","detail":{"retry":true}}]}"#)
                .unwrap();
        assert_eq!(response.errors[0].code.as_str(), "FUTURE_ERROR");
        assert_eq!(response.errors[0].detail, Some(json!({"retry":true})));
        assert!("future-error".parse::<ErrorCode>().is_err());
        assert!("FUTURE ERROR".parse::<ErrorCode>().is_err());
        let tags: TagList = json::from_slice(br#"{"name":"repo","tags":null}"#).unwrap();
        assert_eq!(tags.tags, [] as [String; 0]);
        assert_eq!(serde_json::to_value(tags).unwrap()["tags"], json!([]));
    }

    #[test]
    fn test_arbitrary_reference_input_never_panics_and_successes_round_trip() {
        fn property(value: String) -> bool {
            match value.parse::<Reference>() {
                Ok(reference) => reference.to_string().parse::<Reference>().unwrap() == reference,
                Err(_) => true,
            }
        }
        quickcheck::QuickCheck::new()
            .tests(2000)
            .quickcheck(property as fn(String) -> bool);
    }
}
