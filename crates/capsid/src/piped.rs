use std::io::{self, IsTerminal, StdinLock};

use capsid_error::{Error, Result};
use capsid_protocol::read_bounded;
use zeroize::Zeroizing;

// Standard input for a secret; a terminal would echo it.
pub(crate) fn stdin(what: &str) -> Result<StdinLock<'static>> {
    let input = io::stdin();
    if input.is_terminal() {
        return Err(Error::invalid(format!(
            "pipe {what} to stdin; terminal input is refused to prevent echoing it"
        )));
    }
    Ok(input.lock())
}

// The code that a program in a sandbox runs, which `--code` may give instead.
pub(crate) fn code(given: Option<String>) -> Result<String> {
    given.map_or_else(|| Ok(io::read_to_string(io::stdin())?), Ok)
}

// A secret of at most `most` bytes of text, without the space around it.
pub(crate) fn secret(what: &str, most: u64) -> Result<Zeroizing<String>> {
    let bytes = Zeroizing::new(read_bounded(stdin(what)?, most)?);
    let text = str::from_utf8(&bytes)
        .map_err(|error| Error::invalid(format!("{what} is not UTF-8")).with_source(error))?;
    Ok(Zeroizing::new(text.trim().to_owned()))
}
