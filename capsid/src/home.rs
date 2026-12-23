use std::{env, path::PathBuf};

// Where the user keeps one kind of file: the directory that `variable` names,
// such as XDG_STATE_HOME, or `fallback` under their home.
pub(crate) fn directory(variable: &str, fallback: &str) -> Option<PathBuf> {
    env::var_os(variable)
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(fallback)))
}
