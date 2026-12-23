use std::{fs, path::Path};

use capsid_core::testing::Result;

const PAGES: &str = "../www/docs/content/docs";

pub(crate) struct Page {
    // Relative to the folder of the pages.
    pub(crate) name: String,

    pub(crate) blocks: Vec<Block>,

    pub(crate) spans: Vec<Span>,
}

// A fenced block of code.
pub(crate) struct Block {
    // The line of its first line of code.
    pub(crate) line: usize,

    pub(crate) language: String,

    pub(crate) title: Option<String>,

    pub(crate) code: String,
}

// Code inside a sentence or a table.
pub(crate) struct Span {
    pub(crate) line: usize,

    pub(crate) code: String,
}

pub(crate) fn all() -> Result<Vec<Page>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(PAGES);
    let mut folders = vec![root.clone()];
    let mut pages = Vec::new();
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(folder)? {
            let path = entry?.path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|extension| extension == "mdx") {
                let name = path.strip_prefix(&root)?.display().to_string();
                pages.push(parse(name, &fs::read_to_string(&path)?));
            }
        }
    }
    pages.sort_by(|one, other| one.name.cmp(&other.name));
    Ok(pages)
}

fn parse(name: String, text: &str) -> Page {
    let mut page = Page {
        name,
        blocks: Vec::new(),
        spans: Vec::new(),
    };
    let mut open: Option<(Block, usize)> = None;
    for (index, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        let indent = line.len() - trimmed.len();
        match (&mut open, trimmed.strip_prefix("```")) {
            (Some(_), Some(rest)) if rest.trim().is_empty() => {
                page.blocks.extend(open.take().map(|(block, _)| block));
            }
            (Some((block, outer)), _) => {
                block.code.push_str(&line[indent.min(*outer)..]);
                block.code.push('\n');
            }
            (None, Some(info)) => {
                let (language, attributes) = info.split_once(' ').unwrap_or((info, ""));
                let title = attributes
                    .split_once("title=\"")
                    .and_then(|(_, rest)| rest.split_once('"'))
                    .map(|(title, _)| title.to_owned());
                let block = Block {
                    line: index + 2,
                    language: language.to_owned(),
                    title,
                    code: String::new(),
                };
                open = Some((block, indent));
            }
            (None, None) => page.spans.extend(spans(line).map(|code| Span {
                line: index + 1,
                code,
            })),
        }
    }
    page
}

fn spans(line: &str) -> impl Iterator<Item = String> {
    line.split('`')
        .skip(1)
        .step_by(2)
        .map(|code| code.replace("\\|", "|"))
}

#[test]
fn test_blocks_and_spans_keep_their_lines() {
    let page = parse(
        "a.mdx".to_owned(),
        "a `b` and `c \\| d`\n\n  ```toml title=\"e.toml\"\n  f = 1\n    g\n  ```\n`h`\n",
    );
    let blocks: Vec<_> = page
        .blocks
        .iter()
        .map(|block| {
            (
                block.line,
                block.language.as_str(),
                block.title.as_deref(),
                block.code.as_str(),
            )
        })
        .collect();
    assert_eq!(blocks, [(4, "toml", Some("e.toml"), "f = 1\n  g\n")]);
    let spans: Vec<_> = page
        .spans
        .iter()
        .map(|span| (span.line, span.code.as_str()))
        .collect();
    assert_eq!(spans, [(1, "b"), (1, "c | d"), (7, "h")]);
}
