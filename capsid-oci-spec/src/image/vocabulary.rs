// Derived from oci-spec-rs 7333834, Copyright 2021 youki team; Apache-2.0.
use crate::{Validate, ValidationError, validation::identifier};

const MAX_MEDIA_TYPE_PART_BYTES: usize = 127;

capsid_core::named_enum! {
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub enum MediaType {
        Descriptor = "application/vnd.oci.descriptor.v1+json",
        LayoutHeader = "application/vnd.oci.layout.header.v1+json",
        ImageManifest = "application/vnd.oci.image.manifest.v1+json",
        ImageIndex = "application/vnd.oci.image.index.v1+json",
        ImageLayer = "application/vnd.oci.image.layer.v1.tar",
        ImageLayerGzip = "application/vnd.oci.image.layer.v1.tar+gzip",
        ImageLayerZstd = "application/vnd.oci.image.layer.v1.tar+zstd",
        ImageLayerNonDistributable = "application/vnd.oci.image.layer.nondistributable.v1.tar",
        ImageLayerNonDistributableGzip = "application/vnd.oci.image.layer.nondistributable.v1.tar+gzip",
        ImageLayerNonDistributableZstd = "application/vnd.oci.image.layer.nondistributable.v1.tar+zstd",
        ImageConfig = "application/vnd.oci.image.config.v1+json",
        EmptyJson = "application/vnd.oci.empty.v1+json",
        DockerManifestList = "application/vnd.docker.distribution.manifest.list.v2+json",
        DockerManifest = "application/vnd.docker.distribution.manifest.v2+json",
        DockerContainerConfig = "application/vnd.docker.container.image.v1+json",
        DockerLayerGzip = "application/vnd.docker.image.rootfs.diff.tar.gzip",
        _ => Other(String),
    }
    check = media_type;
    error = ValidationError;
}

impl Validate for MediaType {
    fn validate(&self) -> Result<(), ValidationError> {
        media_type(self.as_str())
    }
}

capsid_core::named_enum! {
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub enum Os {
        Aix = "aix",
        Android = "android",
        Darwin = "darwin",
        DragonFlyBsd = "dragonfly",
        FreeBsd = "freebsd",
        Hurd = "hurd",
        Illumos = "illumos",
        Ios = "ios",
        Js = "js",
        Linux = "linux",
        Nacl = "nacl",
        NetBsd = "netbsd",
        OpenBsd = "openbsd",
        Plan9 = "plan9",
        Solaris = "solaris",
        Windows = "windows",
        Zos = "zos",
        _ => Other(String),
    }
    check = identifier;
    error = ValidationError;
}

impl Validate for Os {
    fn validate(&self) -> Result<(), ValidationError> {
        identifier(self.as_str())
    }
}

capsid_core::named_enum! {
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub enum Arch {
        I386 = "386",
        Amd64 = "amd64",
        Amd64p32 = "amd64p32",
        Arm = "arm",
        ArmBe = "armbe",
        Arm64 = "arm64",
        Arm64Be = "arm64be",
        LoongArch64 = "loong64",
        Mips = "mips",
        Mipsle = "mipsle",
        Mips64 = "mips64",
        Mips64le = "mips64le",
        Mips64p32 = "mips64p32",
        Mips64p32le = "mips64p32le",
        PowerPc = "ppc",
        PowerPc64 = "ppc64",
        PowerPc64le = "ppc64le",
        RiscV = "riscv",
        RiscV64 = "riscv64",
        S390 = "s390",
        S390x = "s390x",
        Sparc = "sparc",
        Sparc64 = "sparc64",
        Wasm = "wasm",
        _ => Other(String),
    }
    check = identifier;
    error = ValidationError;
}

impl Validate for Arch {
    fn validate(&self) -> Result<(), ValidationError> {
        identifier(self.as_str())
    }
}

fn media_type(value: &str) -> Result<(), ValidationError> {
    let Some((kind, subtype)) = value.split_once('/') else {
        return Err(ValidationError::invalid("expected a media type"));
    };
    let valid = |part: &str| {
        !part.is_empty()
            && part.len() <= MAX_MEDIA_TYPE_PART_BYTES
            && part
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"!#$&-^_.+".contains(&c))
            && part.as_bytes()[0].is_ascii_alphanumeric()
    };
    if !valid(kind) || !valid(subtype) {
        return Err(ValidationError::invalid("invalid media type"));
    }
    Ok(())
}
