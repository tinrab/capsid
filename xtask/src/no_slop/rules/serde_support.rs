use syn::{Attribute, Meta, Path, Token, punctuated::Punctuated};

use super::path_name;

pub(crate) fn derives_deserialize(attributes: &[Attribute]) -> bool {
    derives(attributes, "Deserialize")
}

pub(crate) fn derives_serialize(attributes: &[Attribute]) -> bool {
    derives(attributes, "Serialize")
}

fn derives(attributes: &[Attribute], name: &str) -> bool {
    attributes.iter().any(|attribute| {
        attribute.path().is_ident("derive")
            && attribute
                .parse_args_with(Punctuated::<Path, Token![,]>::parse_terminated)
                .is_ok_and(|paths| {
                    paths
                        .iter()
                        .any(|path| path.segments.last().is_some_and(|last| last.ident == name))
                })
    })
}

// The names of the options in an item's or a field's `#[serde(..)]` attributes.
pub(crate) fn serde_options(attributes: &[Attribute]) -> Vec<String> {
    attributes
        .iter()
        .filter(|attribute| attribute.path().is_ident("serde"))
        .filter_map(|attribute| {
            attribute
                .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
                .ok()
        })
        .flatten()
        .map(|option| path_name(option.path()))
        .collect()
}
