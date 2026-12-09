use capsid_oci_spec::image::{Arch, Descriptor, ImageConfiguration, Os};

pub fn descriptor_matches(descriptor: &Descriptor) -> bool {
    descriptor.platform.as_ref().is_none_or(|platform| {
        supported(
            &platform.os,
            &platform.architecture,
            platform.variant.as_deref(),
            platform.os_features.as_deref(),
        )
    })
}

pub(crate) fn configuration_matches(config: &ImageConfiguration) -> bool {
    supported(
        &config.os,
        &config.architecture,
        config.variant.as_deref(),
        config.os_features.as_deref(),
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
    use capsid_core::testing::Result;
    use capsid_oci_spec::image::Platform;
    use serde_json::json;

    use super::*;

    #[test]
    fn test_profiles_and_oci_platform_field_names() -> Result {
        for (changes, expected) in [
            (json!({}), true),
            (json!({"variant":"v1"}), true),
            (json!({"variant":"v2"}), false),
            (json!({"architecture":"arm64"}), false),
            (json!({"os":"windows"}), false),
            (json!({"os.features":[]}), true),
            (json!({"os.features":["required"]}), false),
            (json!({"os_features":["required"]}), true),
        ] {
            let mut value = json!({"os":"linux","architecture":"amd64"});
            if let (Some(value), Some(changes)) = (value.as_object_mut(), changes.as_object()) {
                value.extend(changes.clone());
            }
            let platform: Platform = serde_json::from_value(value)?;
            assert_eq!(
                supported(
                    &platform.os,
                    &platform.architecture,
                    platform.variant.as_deref(),
                    platform.os_features.as_deref()
                ),
                expected
            );
        }
        Ok(())
    }
}
