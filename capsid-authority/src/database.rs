use std::path::{Path, PathBuf};

use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

named_enum! {
    // The replicated databases a controller keeps, named in the log and in
    // each proposed change.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub(crate) enum Database {
        Controller = "controller",
        Registry = "registry",
    }
}

impl Database {
    pub(crate) fn schema(self) -> &'static str {
        match self {
            Self::Controller => CONTROLLER,
            Self::Registry => REGISTRY,
        }
    }

    pub(crate) fn path(self, controller: &Path) -> PathBuf {
        match self {
            Self::Controller => controller.to_owned(),
            Self::Registry => registry_path(controller),
        }
    }
}

pub fn registry_path(controller: &Path) -> PathBuf {
    let mut name = controller.as_os_str().to_os_string();
    name.push(".registry");
    PathBuf::from(name)
}

pub(crate) const CONTROLLER: &str = include_str!("controller.sql");

pub(crate) const REGISTRY: &str = include_str!("registry.sql");
