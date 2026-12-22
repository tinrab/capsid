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

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_kind_is_bound_once_per_name_and_up_to_the_limit() -> Result {
        let names = (0..=MAX_BINDINGS)
            .map(|index| Name::create(format!("n{index}")))
            .collect::<crate::Result<Vec<_>>>()?;
        assert!(check_bindings("ledger", &names[1..]).is_ok());
        assert!(check_bindings("ledger", &names).is_err());
        assert!(check_bindings("ledger", [&names[0], &names[0]]).is_err());
        Ok(())
    }
}
