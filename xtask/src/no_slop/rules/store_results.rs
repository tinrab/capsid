use syn::{
    File, GenericArgument, PathArguments, Type, TypePath,
    spanned::Spanned as _,
    visit::{self, Visit},
};

use crate::no_slop::{context::Context, diagnostic::Diagnostic};

pub(crate) fn check(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    struct Check<'a> {
        context: &'a Context<'a>,

        findings: Vec<Diagnostic>,
    }

    impl<'ast> Visit<'ast> for Check<'_> {
        fn visit_type_path(&mut self, ty: &'ast TypePath) {
            if let Some(segment) = ty.path.segments.last()
                && segment.ident == "Result"
                && let PathArguments::AngleBracketed(arguments) = &segment.arguments
                && arguments.args.len() == 2
                && matches!(
                    arguments.args.last(),
                    Some(GenericArgument::Type(Type::Path(error)))
                        if error.path.segments.last().is_some_and(|last| last.ident == "StoreError")
                )
            {
                self.findings.push(self.context.report(
                    "require-store-result",
                    ty.span(),
                    "`Result<T, StoreError>` spells out the storage result alias",
                    "Use `capsid_database::Result<T>`.",
                ));
            }

            visit::visit_type_path(self, ty);
        }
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
    fn test_a_spelled_out_store_result_is_reported() {
        let code = "fn read() -> Result<u64, StoreError> { todo!() }\nfn ok() -> Result<u64> { todo!() }\n";
        assert_eq!(findings(check, code).len(), 1);
    }
}
