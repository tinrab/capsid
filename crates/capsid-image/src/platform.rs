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
