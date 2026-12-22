use syn::{
    Fields, File, ItemEnum,
    visit::{self, Visit},
};

use super::serde_support::{derives_deserialize, derives_serialize, serde_options};
use crate::no_slop::{context::Context, diagnostic::Diagnostic};

// Crates outside the reach of `capsid-core`'s conventions: the OCI models come
// from a generator, and the checker stands alone.
const OTHER_CRATES: &[&str] = &["capsid-oci-spec", "xtask"];

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_item_enum(&mut self, item: &'ast ItemEnum) {
            let units = !item.variants.is_empty()
                && item
                    .variants
                    .iter()
                    .all(|variant| matches!(variant.fields, Fields::Unit));
            let named = derives_serialize(&item.attrs) || derives_deserialize(&item.attrs);
            let converted = serde_options(&item.attrs)
                .iter()
                .any(|option| matches!(option.as_str(), "from" | "try_from" | "into"));
            if units && named && !converted && !self.context.is_test(item.ident.span()) {
                self.findings.push(self.context.report(
                    "require-named-enum",
                    item.ident.span(),
                    format!("the names of `{}` come from a serde attribute", item.ident),
                    "Declare it with `capsid_core::named_enum!`, which writes the serde names, `as_str`, `ALL`, `Display`, and `FromStr` from one table.",
                ));
            }

            visit::visit_item_enum(self, item);
        }
    }

    if OTHER_CRATES
        .iter()
        .any(|name| context.path.starts_with(name))
    {
        return Vec::new();
    }

    let mut check = Check {
        context,
        findings: Vec::new(),
    };
    check.visit_file(file);
    check.findings
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::no_slop::testing::findings;

    #[test]
    fn test_plain_unit_enums_with_names_are_reported() {
        let code = r#"
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase { Running, Stopped }
#[derive(Serialize)]
enum Kind { Volume }
"#;
        assert_eq!(findings(check, code).len(), 2);
    }

    #[test]
    fn test_other_enums_are_accepted() {
        let code = r#"
capsid_core::named_enum! {
    #[derive(Debug, Clone, Copy, Serialize, Deserialize)]
    enum Phase { Running = "running" }
}
#[derive(Serialize)]
enum Item { One(u64), Two }
#[derive(Debug)]
enum Mode { Fast, Slow }
#[derive(Deserialize)]
#[serde(try_from = "u8")]
enum Level { Low, High }
"#;
        assert_eq!(findings(check, code), [] as [String; 0]);
    }
}
