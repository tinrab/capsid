#![allow(clippy::unwrap_used)]
#[cfg(any(feature = "image", feature = "runtime"))]
use cell_oci_spec::Validate;
#[cfg(any(feature = "image", feature = "runtime", feature = "distribution"))]
use cell_oci_spec::json;
use cell_oci_spec::{DescriptorSize, Digest, DigestAlgorithm};
use serde_json::Value;
#[cfg(any(feature = "image", feature = "runtime", feature = "distribution"))]
use serde_json::json;
use sha2::{Digest as _, Sha256};

#[test]
fn test_checked_digest_and_size_boundaries() {
    let sha = cell_oci_spec::Sha256Digest::from_hex(&"a".repeat(64)).unwrap();
    assert_eq!(sha.hex(), "a".repeat(64));
    assert!(
        "sha512:abcd"
            .parse::<cell_oci_spec::Sha256Digest>()
            .is_err()
    );
    assert_eq!(
        serde_json::from_value::<cell_oci_spec::Sha256Digest>(serde_json::to_value(&sha).unwrap())
            .unwrap(),
        sha
    );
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
        DescriptorSize::try_from(i64::MAX as u64).unwrap().get(),
        i64::MAX as u64
    );
    assert!(DescriptorSize::try_from(i64::MAX as u64 + 1).is_err());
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
    assert_eq!(rows.as_array().unwrap().len(), 85);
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
    use cell_oci_spec::image::*;

    use super::*;

    #[test]
    fn test_dotted_fields_aliases_extensions_and_duplicate_keys() {
        let platform:Platform=json::from_slice(br#"{"architecture":"amd64","os":"linux","os.features":["required"],"os.version":"6","x-extra":{"keep":true}}"#).unwrap();
        assert_eq!(
            platform.os_features.as_deref(),
            Some(["required".to_owned()].as_slice())
        );
        let encoded: Value = serde_json::from_slice(&json::to_vec(&platform).unwrap()).unwrap();
        assert_eq!(encoded["os.features"], json!(["required"]));
        assert_eq!(encoded["os.version"], "6");
        assert_eq!(encoded["x-extra"], json!({"keep":true}));
        let alias: Platform = json::from_slice(
            br#"{"architecture":"amd64","os":"linux","os_features":["required"],"os_version":"6"}"#,
        )
        .unwrap();
        assert!(
            serde_json::to_value(alias)
                .unwrap()
                .get("os_features")
                .is_none()
        );
        for bytes in [
            br#"{"architecture":"amd64","os":"linux","os.features":null,"os_features":[]}"#
                .as_slice(),
            br#"{"architecture":"amd64","os":"linux","os":"windows"}"#,
        ] {
            assert!(json::from_slice::<Platform>(bytes).is_err());
        }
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
        assert!(MediaType::from("application/x-future").validate().is_ok());
        assert!(MediaType::from("not a type").validate().is_err());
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
        let _: legacy::ArtifactManifest =
            json::from_slice(include_bytes!("fixtures/upstream/artifact_manifest.json")).unwrap();
    }

    #[test]
    fn test_errors_locate_fields_and_leave_original_bytes_untouched() {
        let bytes=br#" {"schemaVersion":2,"manifests":[{"mediaType":"application/test","digest":"bad","size":0}]} "#;
        let before = Sha256::digest(bytes);
        let error = json::from_slice::<ImageIndex>(bytes).unwrap_err();
        let cell_oci_spec::Error::Decode { path, source } = error else {
            panic!("expected decode error")
        };
        assert!(path.contains("digest"));
        assert!(source.column() > 0);
        assert_eq!(before, Sha256::digest(bytes));
    }
}

#[cfg(feature = "distribution")]
mod distribution {
    use cell_oci_spec::distribution::*;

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
        assert!(tags.tags.is_empty());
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

#[cfg(feature = "runtime")]
mod runtime {
    use cell_oci_spec::runtime::*;

    use super::*;

    #[test]
    fn test_runtime_required_fields_defaults_and_explicit_context() {
        assert!(json::from_slice::<Spec>(b"{}").is_err());
        assert!(json::from_slice::<State>(b"{}").is_err());
        assert_eq!(
            serde_json::to_value(Spec::new()).unwrap(),
            json!({"ociVersion":"1.3.0"})
        );
        assert!(
            Spec::new()
                .validate_for(TargetPlatform::Linux, Stage::Create)
                .is_err()
        );
        let config:Spec=json::from_slice(br#"{"ociVersion":"1.3.0","root":{"path":"rootfs"},"process":{"cwd":"/","user":{"uid":0,"gid":0},"args":["/bin/true"]}}"#).unwrap();
        config
            .validate_for(TargetPlatform::Linux, Stage::Start)
            .unwrap();
        let missing_pid: State = json::from_slice(
            br#"{"ociVersion":"1.3.0","id":"test","status":"running","bundle":"/bundle"}"#,
        )
        .unwrap();
        assert!(missing_pid.validate_for(TargetPlatform::Linux).is_err());
        let extension: State = json::from_slice(
            br#"{"ociVersion":"1.3.0","id":"test","status":"checkpointing","bundle":"/bundle"}"#,
        )
        .unwrap();
        assert_eq!(extension.status.as_str(), "checkpointing");
    }

    #[test]
    fn test_editable_data_and_decoding_share_semantic_validation() {
        let raw =
            br#"{"destination":"/data","uidMappings":[{"containerID":0,"hostID":0,"size":1}]}"#;
        let mut mount: Mount = serde_json::from_slice(raw).unwrap();
        assert!(mount.validate().is_err());
        assert!(json::from_slice::<Mount>(raw).is_err());
        mount.gid_mappings = mount.uid_mappings.clone();
        mount.validate().unwrap();
        let mapping: LinuxIdMapping =
            serde_json::from_value(json!({"hostID":4294967295u64,"containerID":0,"size":2}))
                .unwrap();
        assert!(mapping.validate().is_err());
        assert!(
            json::from_slice::<Linux>(br#"{"namespaces":[{"type":"pid"},{"type":"pid"}]}"#)
                .is_err()
        );
        let cpu: ExecCpuAffinity = json::from_slice(br#"{"final":""}"#).unwrap();
        assert_eq!(cpu.final_affinity.as_deref(), Some(""));
        for value in ["3-1", "1,,2", "4294967296", "0-", "a"] {
            assert!(
                json::from_slice::<ExecCpuAffinity>(
                    &serde_json::to_vec(&json!({"final":value})).unwrap()
                )
                .is_err()
            );
        }
        assert!(json::from_slice::<LinuxMemory>(br#"{"swappiness":101}"#).is_err());
        let _: Scheduler = json::from_slice(br#"{"policy":"SCHED_DEADLINE"}"#).unwrap();
        let _: LinuxMemoryPolicy = json::from_slice(br#"{"mode":"MPOL_DEFAULT"}"#).unwrap();
        assert!(json::from_slice::<LinuxMemoryPolicy>(br#"{"mode":"MPOL_BIND"}"#).is_err());
        assert!(
            json::from_slice::<LinuxMemoryPolicy>(br#"{"mode":"MPOL_DEFAULT","nodes":"0"}"#)
                .is_err()
        );
        let _: LinuxWeightDevice =
            json::from_slice(br#"{"major":1,"minor":1,"weight":1}"#).unwrap();
        assert!(json::from_slice::<LinuxWeightDevice>(br#"{"major":1,"minor":1}"#).is_err());
        assert!(
            json::from_slice::<LinuxSeccomp>(
                br#"{"defaultAction":"SCMP_ACT_ALLOW","defaultErrnoRet":1}"#
            )
            .is_err()
        );
        let _: LinuxSeccomp =
            json::from_slice(br#"{"defaultAction":"SCMP_ACT_ERRNO","defaultErrnoRet":1}"#).unwrap();
        assert!(
            json::from_slice::<LinuxSeccompArg>(br#"{"index":6,"value":0,"op":"SCMP_CMP_EQ"}"#)
                .is_err()
        );
    }

    #[test]
    fn test_foreign_platform_data_is_independent_of_build_host() {
        let windows:Spec=json::from_slice(br#"{"ociVersion":"1.3.0","windows":{"layerFolders":["C:\\layers"],"hyperv":{}},"process":{"cwd":"C:\\work","commandLine":"cmd.exe"}}"#).unwrap();
        windows
            .validate_for(TargetPlatform::Windows, Stage::Start)
            .unwrap();
        let freebsd:Spec=json::from_slice(br#"{"ociVersion":"1.3.0","root":{"path":"rootfs"},"freebsd":{"devices":[{"path":"null"}],"jail":{"vnet":"new"}}}"#).unwrap();
        freebsd
            .validate_for(TargetPlatform::FreeBsd, Stage::Create)
            .unwrap();
        let vm:Vm=json::from_slice(br#"{"kernel":{"path":"/kernel"},"image":{"path":"/disk"},"hwConfig":{"vcpus":2,"memory":128,"deviceTree":"/tree"}}"#).unwrap();
        assert_eq!(vm.hw_config.unwrap().vcpus, Some(2));
    }

    #[test]
    fn test_inherited_runtime_documents_decode() {
        for bytes in [
            include_bytes!("fixtures/upstream/sample.json").as_slice(),
            include_bytes!("fixtures/upstream/sample_zos.json"),
        ] {
            let _: Spec = json::from_slice(bytes).unwrap();
        }
        let _: State =
            json::from_slice(include_bytes!("fixtures/upstream/sample_state.json")).unwrap();
        // This inherited sample is malformed: required layerFolders is null.
        assert!(
            json::from_slice::<Spec>(include_bytes!("fixtures/upstream/sample_windows.json"))
                .is_err()
        );
    }
}
