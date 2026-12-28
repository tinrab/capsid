use std::{borrow::Cow, env, path::Path};

use crate::{
    context::{CONFIG_ENV, CREDENTIALS_ENV},
    session,
};

// How a shell on this machine runs the CLI against the same project of the
// same cluster.
pub(crate) fn command_line(target: session::Target<'_>) -> String {
    let mut words = Vec::new();
    for name in [CONFIG_ENV, CREDENTIALS_ENV] {
        if let Ok(value) = env::var(name) {
            words.push(format!("{name}={}", quote(&value)));
        }
    }

    let program = env::args().next();
    words.push(quote(program.as_deref().unwrap_or("capsid")).into_owned());
    let socket = target.socket.map(Path::to_string_lossy);
    for (option, value) in [
        ("--context", target.context),
        ("--socket", socket.as_deref()),
        ("--project", target.project),
    ] {
        if let Some(value) = value {
            words.push(format!("{option} {}", quote(value)));
        }
    }
    words.join(" ")
}

// One word of a shell's command line. A name in a sandbox may hold anything.
pub(crate) fn quote(word: &str) -> Cow<'_, str> {
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"_-./:@%+=,".contains(&byte);
    if !word.is_empty() && word.bytes().all(plain) {
        word.into()
    } else {
        format!("'{}'", word.replace('\'', r"'\''")).into()
    }
}
