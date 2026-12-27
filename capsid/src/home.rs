use std::{env, path::PathBuf};

// Where the user keeps one kind of file: the directory that `variable` names,
// such as XDG_STATE_HOME, or `fallback` under their home.
pub(crate) fn directory(variable: &str, fallback: &str) -> Option<PathBuf> {
    env::var_os(variable)
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(fallback)))
}

// Where the CLI keeps what it can make again, or none when the user has no home.
pub(crate) fn cache_directory() -> Option<PathBuf> {
    Some(directory("XDG_CACHE_HOME", ".cache")?.join("capsid"))
}
