//! Linux amd64 selection for the current x86_64 guest backend.

use oci_spec::image::{Arch, Descriptor, ImageConfiguration, Os};

/// Whether a descriptor can contain an image for this backend.
///
/// An omitted platform permits inspection; the configuration still has to match.
pub fn descriptor_matches(descriptor: &Descriptor) -> bool {
    descriptor.platform().as_ref().is_none_or(|platform| {
        supported(
            platform.os(),
            platform.architecture(),
            platform.variant().as_deref(),
            platform.os_features().as_deref(),
        )
    })
}

/// Whether an image configuration targets Linux amd64 baseline CPUs without
/// additional mandatory OS features. An absent variant and `v1` are supported.
pub fn configuration_matches(config: &ImageConfiguration) -> bool {
    supported(
        config.os(),
        config.architecture(),
        config.variant().as_deref(),
        config.os_features().as_deref(),
    )
}

fn supported(
    os: &Os,
    architecture: &Arch,
    variant: Option<&str>,
    os_features: Option<&[String]>,
) -> bool {
    os == &Os::Linux
        && architecture == &Arch::Amd64
        && variant.is_none_or(|variant| variant == "v1")
        && os_features.is_none_or(<[String]>::is_empty)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn profiles_and_oci_platform_field_names() -> Result<(), serde_json::Error> {
        for (changes, expected) in [
            (json!({}), true),
            (json!({"variant":"v1"}), true),
            (json!({"variant":"v2"}), false),
            (json!({"architecture":"arm64"}), false),
            (json!({"os":"windows"}), false),
            (json!({"os.features":[]}), true),
            (json!({"os.features":["required"]}), false),
            (json!({"os_features":["required"]}), false),
        ] {
            let mut value = json!({"os":"linux","architecture":"amd64"});
            if let (Some(value), Some(changes)) = (value.as_object_mut(), changes.as_object()) {
                value.extend(changes.clone());
            }
            let platform: oci_spec::image::Platform = serde_json::from_value(value)?;
            assert_eq!(
                supported(
                    platform.os(),
                    platform.architecture(),
                    platform.variant().as_deref(),
                    platform.os_features().as_deref()
                ),
                expected
            );
        }
        let platform: oci_spec::image::Platform = serde_json::from_value(json!({
            "os":"linux", "architecture":"amd64", "os_features":["required"], "os_version":"6"
        }))?;
        let encoded = serde_json::to_value(platform)?;
        assert_eq!(encoded["os.features"], json!(["required"]));
        assert_eq!(encoded["os.version"], "6");
        assert!(encoded.get("os_features").is_none());
        assert!(encoded.get("os_version").is_none());
        assert!(
            serde_json::from_value::<oci_spec::image::Platform>(json!({
                "os":"linux", "architecture":"amd64", "os.features":[], "os_features":["required"]
            }))
            .is_err()
        );
        Ok(())
    }
}
