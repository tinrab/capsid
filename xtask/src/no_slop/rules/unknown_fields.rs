use std::{iter, path::Path};

use proc_macro2::Ident;
use syn::{
    Attribute, Fields, File, ItemEnum, ItemStruct,
    visit::{self, Visit},
};

use super::serde_support::{derives_deserialize, serde_options};
use crate::no_slop::{context::Context, diagnostic::Diagnostic};

// The OCI documents that other programs write.
const OPEN_CRATE: &str = "capsid-oci-spec";

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl Check<'_> {
        fn container<'f>(
            &mut self,
            ident: &Ident,
            attributes: &[Attribute],
            mut fields: impl Iterator<Item = &'f Fields>,
        ) {
            if derives_deserialize(attributes)
                && !serde_options(attributes).iter().any(|option| {
                    matches!(
                        option.as_str(),
                        "deny_unknown_fields" | "transparent" | "from" | "try_from"
                    )
                })
                && fields.any(open)
                && !self.context.is_test(ident.span())
            {
                self.findings.push(self.context.report(
                    "require-deny-unknown-fields",
                    ident.span(),
                    format!("`{ident}` accepts fields it doesn't know"),
                    "Add `#[serde(deny_unknown_fields)]`; for a document that another party writes, or a type that `#[serde(flatten)]` embeds, say so in a local exception.",
                ));
            }
        }
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
            self.container(&item.ident, &item.attrs, iter::once(&item.fields));
            visit::visit_item_struct(self, item);
        }

        fn visit_item_enum(&mut self, item: &'ast ItemEnum) {
            self.container(
                &item.ident,
                &item.attrs,
                item.variants.iter().map(|variant| &variant.fields),
            );
            visit::visit_item_enum(self, item);
        }
    }

    if context.path.starts_with(Path::new(OPEN_CRATE)) {
        return Vec::new();
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

// Serde can't refuse unknown fields beside a flattened one.
fn open(fields: &Fields) -> bool {
    let Fields::Named(fields) = fields else {
        return false;
    };
    !fields.named.iter().any(|field| {
        serde_options(&field.attrs)
            .iter()
            .any(|option| option == "flatten")
    })
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::{findings, findings_in};

    #[test]
    fn test_open_containers_are_reported() {
        let code = r#"
#[derive(Debug, Serialize, Deserialize)]
struct Record { id: u64 }
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Message { Start { id: u64 }, Stop }
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[derive(serde::Deserialize)]
struct Reply { id: u64 }
"#;
        assert_eq!(findings(check, code).len(), 3);
    }

    #[test]
    fn test_closed_and_exempt_containers_are_accepted() {
        let code = r#"
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
struct Record { id: u64 }
#[derive(Deserialize)]
#[serde(try_from = "String")]
struct Text { value: String }
#[derive(Deserialize)]
struct Outer { #[serde(flatten)] inner: Inner, id: u64 }
#[derive(Deserialize)]
struct Id(u64);
#[derive(Deserialize)]
enum Item { One(u64), Two }
#[derive(Serialize)]
struct Written { id: u64 }

#[cfg(test)]
mod tests {
    #[derive(Deserialize)]
    struct Seen { id: u64 }
}
"#;
        assert_eq!(findings(check, code), [] as [String; 0]);
        assert_eq!(
            findings_in(
                check,
                "capsid-oci-spec/src/image/index.rs",
                "#[derive(Deserialize)]\nstruct Index { manifests: Vec<u8> }\n",
            ),
            [] as [String; 0]
        );
    }
}
