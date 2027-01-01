use std::{fmt, num::NonZeroU32, str::FromStr};

use capsid_core::is_default;
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    Error, IMAGE_ALIAS, ImageNameId, InstanceId, Name, ProjectId, RegistryReference, RequestId,
    Result,
    access::Principal,
    image::{AssetImage, Image, request::ImageOperation},
    project::Share,
    time::UnixMillis,
};

// How many versions a name keeps, besides its current one and those that
// something uses.
pub const KEPT_VERSIONS: usize = 16;

const DIGEST_PREFIX: &str = "sha256:";

// What a launch or a command names an image by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImageSelector {
    // An image that the project has under any name.
    Id(ContentDigest),

    // `app`, which is its current version, or `app@3`.
    Name {
        name: String,

        version: Option<NonZeroU32>,
    },
}

impl ImageSelector {
    // The name, for a command that takes all of its versions.
    pub fn into_name(self) -> Result<String> {
        match self.into_version()? {
            (name, None) => Ok(name),
            (name, Some(version)) => Err(Error::invalid(format!(
                "name the image {name} without a version, since every version is meant instead of {version}"
            ))),
        }
    }

    // The name, with the version if one is meant.
    pub fn into_version(self) -> Result<(String, Option<NonZeroU32>)> {
        match self {
            Self::Name { name, version } => Ok((name, version)),
            Self::Id(_) => Err(Error::invalid(
                "name the image, such as app or app@3, instead of its digest",
            )),
        }
    }
}

impl FromStr for ImageSelector {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value.starts_with(DIGEST_PREFIX) {
            return Ok(Self::Id(value.parse()?));
        }

        let numbered = value.rsplit_once('@').filter(|(_, number)| {
            !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
        });
        let Some((name, number)) = numbered else {
            return Ok(Self::Name {
                name: value.to_owned(),
                version: None,
            });
        };
        let version = number.parse().map_err(|error| {
            Error::invalid(format!("{number:?} is no version of an image")).with_source(error)
        })?;
        Ok(Self::Name {
            name: name.to_owned(),
            version: Some(version),
        })
    }
}

impl fmt::Display for ImageSelector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(id) => id.fmt(formatter),
            Self::Name {
                name,
                version: Some(version),
            } => write!(formatter, "{name}@{version}"),
            Self::Name {
                name,
                version: None,
            } => name.fmt(formatter),
        }
    }
}

// Checks a name that somebody gives an image.
pub fn validate_name(name: &str) -> Result<()> {
    IMAGE_ALIAS.validate(name)?;
    if name.starts_with(DIGEST_PREFIX) {
        return Err(Error::invalid(format!(
            "the image name {name} looks like a digest; use another one"
        )));
    }

    if AssetImage::named(name).is_some() {
        return Err(Error::invalid(format!(
            "the image name {name} is Capsid's own; use another one"
        )));
    }
    Ok(())
}

// One version of a name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Tagged {
    pub name: String,

    pub number: u32,

    pub image: ContentDigest,
}

impl fmt::Display for Tagged {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}@{}", self.name, self.number)
    }
}

// Where a version came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImageOrigin"))]
pub enum Origin {
    Pull {
        reference: RegistryReference,

        // What the reference led to: an index, or the manifest itself.
        digest: ContentDigest,
    },

    Import,

    // `capsid build`, of the context `NAME:VERSION` unless the Dockerfile was
    // all that it had.
    Build {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context: Option<String>,
    },

    Commit {
        instance: InstanceId,

        name: Name,
    },

    // Another name's version, such as `app@3`, or an image by its digest.
    Tag {
        image: String,

        // The project that shares the name, if it's another one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<ProjectId>,
    },
}

impl fmt::Display for Origin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pull { reference, .. } => write!(formatter, "pull of {reference}"),
            Self::Import => formatter.write_str("import"),
            Self::Build {
                context: Some(context),
            } => write!(formatter, "build of {context}"),
            Self::Build { context: None } => formatter.write_str("build"),
            Self::Commit { name, .. } => write!(formatter, "commit of {name}"),
            Self::Tag { image, .. } => write!(formatter, "tag of {image}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImageVersion"))]
pub struct Version {
    pub number: u32,

    pub image: ContentDigest,

    // The size of its blobs.
    pub bytes: u64,

    pub origin: Origin,

    pub created_at: UnixMillis,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,
}

// A name with its current version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NamedImage {
    pub id: ImageNameId,

    // The project that holds the name.
    pub project: ProjectId,

    pub name: String,

    pub share: Share,

    // Held by a project above the caller's or by any other, rather than by the
    // caller's own.
    #[serde(default, skip_serializing_if = "is_default")]
    pub foreign: bool,

    pub current: Version,

    // When something was last launched by the name, to the hour.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_at: Option<UnixMillis>,
}

impl NamedImage {
    pub fn tagged(&self) -> Tagged {
        Tagged {
            name: self.name.clone(),
            number: self.current.number,
            image: self.current.image.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ImageList {
    pub images: Vec<NamedImage>,

    // The requests for images that aren't done.
    pub requests: Vec<ImageOperation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ImageHistory {
    pub name: NamedImage,

    // From the newest.
    pub versions: Vec<Version>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ImageInspection {
    // Nothing for an image that the project has only as a step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<NamedImage>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<Version>,

    pub image: Image,
}

// Pushes an image that the project sees to a registry tag, with the project's
// login for that registry.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PushRequest {
    pub image: String,

    pub reference: RegistryReference,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PushReceipt {
    pub reference: RegistryReference,

    pub manifest: ContentDigest,
}

impl fmt::Display for PushReceipt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}@{}", self.reference, self.manifest)
    }
}

// Shares an image name of the selected project with the projects below it or
// with every project, or makes it private again.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareRequest {
    pub name: String,

    pub share: Share,
}

// Makes a version of `name` from an image that the project sees.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImageTagRequest"))]
pub struct TagRequest {
    pub request_id: RequestId,

    pub image: String,

    pub name: String,
}

// Moves a name to one of its versions, or to the one before its current one.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImageRollbackRequest"))]
pub struct RollbackRequest {
    pub request_id: RequestId,

    // `app` or `app@3`.
    pub image: String,
}

// Removes a name with all of its versions, or one version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImageRemoveRequest"))]
pub struct RemoveRequest {
    // `app` or `app@3`.
    pub image: String,
}

// Removes the names and the steps that nothing uses.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ImagePruneRequest"))]
pub struct PruneRequest {
    // Spares a name that something was launched by, or that got a version, and
    // a step that a build or a launch used, within this time.
    #[serde(default)]
    pub unused_for_ms: u64,
}

// What a command removed.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RemovedImages {
    pub versions: Vec<Tagged>,

    // How many steps of builds went.
    #[serde(default, skip_serializing_if = "is_default")]
    pub steps: usize,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_only_a_number_after_the_last_at_is_a_version() -> Result {
        let digest = "sha256:".to_owned() + &"a".repeat(64);
        let pinned = format!("registry.example/team/app@{digest}");
        for (text, name, version) in [
            ("app", "app", None),
            ("app@3", "app", NonZeroU32::new(3)),
            (
                "registry.example/app:v2@4",
                "registry.example/app:v2",
                NonZeroU32::new(4),
            ),
            (&pinned, &pinned, None),
        ] {
            let selector = ImageSelector::Name {
                name: name.to_owned(),
                version,
            };
            assert_eq!(text.parse::<ImageSelector>()?, selector);
            assert_eq!(selector.to_string(), text);
        }

        assert!(matches!(digest.parse()?, ImageSelector::Id(_)));
        assert!("app@0".parse::<ImageSelector>().is_err());
        Ok(())
    }
}
