use syn::{
    Block, Expr, File, Stmt, StmtMacro,
    spanned::Spanned,
    visit::{self, Visit},
};

use super::readable_spacing::separating_edit;
use crate::no_slop::{context::Context, diagnostic::Diagnostic};

type StatementCheck = fn(&[Stmt], &Context<'_>, &mut Vec<Diagnostic>);

struct Blocks<'a> {
    context: &'a Context<'a>,

    statement_check: StatementCheck,

    findings: Vec<Diagnostic>,
}

impl<'ast> Visit<'ast> for Blocks<'_> {
    fn visit_block(&mut self, block: &'ast Block) {
        let tested = block
            .stmts
            .first()
            .is_some_and(|statement| self.context.is_test(statement.span()));
        if !tested {
            (self.statement_check)(&block.stmts, self.context, &mut self.findings);
        }

        visit::visit_block(self, block);
    }
}

fn check_blocks(
    file: &File,
    context: &Context<'_>,
    statement_check: StatementCheck,
) -> Vec<Diagnostic> {
    let mut blocks = Blocks {
        context,
        statement_check,
        findings: Vec::new(),
    };
    blocks.visit_file(file);
    blocks.findings
}

fn is_multi_line_block(statement: &Stmt) -> bool {
    let Stmt::Expr(expression, _) = statement else {
        return false;
    };
    let span = statement.span();
    matches!(
        expression,
        Expr::If(_)
            | Expr::Match(_)
            | Expr::ForLoop(_)
            | Expr::While(_)
            | Expr::Loop(_)
            | Expr::Block(_)
            | Expr::Unsafe(_)
    ) && span.start().line != span.end().line
}

fn returns_value(statement: &Stmt) -> bool {
    matches!(
        statement,
        Stmt::Expr(_, None)
            | Stmt::Expr(Expr::Return(_), _)
            | Stmt::Macro(StmtMacro {
                semi_token: None,
                ..
            })
    )
}

fn blocks_without_blank(
    statements: &[Stmt],
    context: &Context<'_>,
    findings: &mut Vec<Diagnostic>,
) {
    for (index, pair) in statements.windows(2).enumerate() {
        let final_return = index + 2 == statements.len() && returns_value(&pair[1]);
        if final_return || !is_multi_line_block(&pair[0]) {
            continue;
        }

        let next = pair[1].span();
        let edit = separating_edit(
            context,
            pair[0].span().byte_range().end,
            next.byte_range().start,
        );
        if let Some((start, end, replacement)) = edit {
            findings.push(
                context
                    .report(
                        "require-blank-after-block",
                        next,
                        "missing blank line after multi-line block",
                        "Insert a blank line before this statement and its leading comments.",
                    )
                    .with_fix(start, end, replacement),
            );
        }
    }
}

pub(crate) fn check_block_endings(file: &File, context: &Context<'_>) -> Vec<Diagnostic> {
    check_blocks(file, context, blocks_without_blank)
}
