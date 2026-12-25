use std::{collections::BTreeSet, str::FromStr};

use capsid_core::UnknownName;

use crate::{
    Name,
    error::{Error, Result},
};

// The most bindings of one kind in a launch or a script.
const MAX_BINDINGS: usize = 16;

pub(crate) fn check_bindings<'a>(
    what: &str,
    names: impl IntoIterator<Item = &'a Name>,
) -> Result<()> {
    let mut seen = BTreeSet::new();
    for name in names {
        if !seen.insert(name) {
            return Err(Error::invalid(format!("{what} {name} is bound twice")));
        }
    }

    if seen.len() > MAX_BINDINGS {
        return Err(Error::invalid(format!(
            "at most {MAX_BINDINGS} bindings to a {what} are allowed"
        )));
    }
    Ok(())
}

// `NAME` or `NAME:ACCESS`, as the CLI takes a binding.
pub(crate) fn parse_binding<A>(value: &str) -> Result<(Name, A)>
where
    A: Default + FromStr<Err = UnknownName>,
{
    let (name, access) = match value.split_once(':') {
        Some((name, access)) => (name, access.parse()?),
        None => (value, A::default()),
    };
    Ok((name.parse()?, access))
}
