use std::fmt::{self, Write as _};

// A Markdown table padded the way oxfmt pads it. A column without text in any
// row is left out.
pub(crate) struct Table {
    heads: Vec<&'static str>,

    rows: Vec<Vec<String>>,
}

impl Table {
    pub(crate) fn new<const N: usize>(heads: [&'static str; N]) -> Self {
        Self {
            heads: heads.to_vec(),
            rows: Vec::new(),
        }
    }

    pub(crate) fn row<const N: usize>(&mut self, cells: [String; N]) {
        self.rows.push(
            cells
                .into_iter()
                .map(|cell| cell.replace('|', "\\|"))
                .collect(),
        );
    }

    pub(crate) fn has_text(&self, column: usize) -> bool {
        self.rows.iter().any(|row| !row[column].is_empty())
    }

    pub(crate) fn render(&self) -> Result<String, fmt::Error> {
        let columns: Vec<usize> = (0..self.heads.len())
            .filter(|column| {
                self.rows
                    .iter()
                    .any(|row| !row[*column].is_empty() && row[*column] != "none")
            })
            .collect();
        let widths: Vec<usize> = columns
            .iter()
            .map(|column| {
                self.rows
                    .iter()
                    .map(|row| row[*column].chars().count())
                    .chain([self.heads[*column].len()])
                    .max()
                    .unwrap_or_default()
            })
            .collect();
        let mut text = String::new();
        let mut line = |cells: Vec<&str>, fill: char| -> fmt::Result {
            for (cell, width) in cells.iter().zip(&widths) {
                let padding = fill.to_string().repeat(width - cell.chars().count());
                write!(text, "| {cell}{padding} ")?;
            }
            text.push_str("|\n");
            Ok(())
        };
        line(
            columns.iter().map(|column| self.heads[*column]).collect(),
            ' ',
        )?;
        line(vec![""; columns.len()], '-')?;
        for row in &self.rows {
            line(
                columns.iter().map(|column| row[*column].as_str()).collect(),
                ' ',
            )?;
        }
        Ok(text)
    }
}

pub(crate) fn code(text: &str) -> String {
    format!("`{text}`")
}

pub(crate) fn list<'a>(names: impl Iterator<Item = &'a str>) -> String {
    names.map(code).collect::<Vec<_>>().join(", ")
}

// Help text as a sentence of its own.
pub(crate) fn sentence(help: &str) -> String {
    let text = escape(help);
    if text.is_empty() || text.ends_with(['.', '!', '?']) {
        text
    } else {
        format!("{text}.")
    }
}

// Help text as Markdown: what MDX would read as a tag, an expression, or
// emphasis is escaped, and options are code. Text in backticks stays as it is.
pub(crate) fn escape(help: &str) -> String {
    help.split('`')
        .enumerate()
        .map(|(index, part)| {
            if index % 2 == 1 {
                code(part)
            } else {
                part.split_inclusive(' ').map(escape_word).collect()
            }
        })
        .collect()
}

fn escape_word(word: &str) -> String {
    let flag: String = word
        .chars()
        .take_while(|character| *character == '-' || character.is_ascii_lowercase())
        .collect();
    if flag.len() > 2 && flag.starts_with("--") {
        return format!("{}{}", code(&flag), &word[flag.len()..]);
    }

    let mut text = String::new();
    for character in word.chars() {
        if matches!(character, '\\' | '<' | '{' | '}' | '*' | '[' | ']') {
            text.push('\\');
        }
        text.push(character);
    }
    text
}

#[test]
fn test_help_text_becomes_markdown() {
    assert_eq!(
        escape("a <b> {c} `d*{e}` --rm-it, *"),
        "a \\<b> \\{c\\} `d*{e}` `--rm-it`, \\*"
    );
    assert_eq!(sentence("Show it"), "Show it.");
}

#[test]
fn test_tables_leave_out_empty_columns() -> fmt::Result {
    let mut table = Table::new(["Option", "Default", "Meaning"]);
    table.row(["`--a`".to_owned(), "none".to_owned(), "x | y".to_owned()]);
    assert_eq!(
        table.render()?,
        "| Option | Meaning |\n| ------ | ------- |\n| `--a`  | x \\| y  |\n"
    );
    Ok(())
}
