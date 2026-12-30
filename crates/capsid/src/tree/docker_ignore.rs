use std::path::{Component, Path};

use crate::tree::GIT;

const BYTE_ORDER_MARK: char = '\u{feff}';

const PARENT: &str = "..";

const WILDCARDS: [char; 4] = ['*', '?', '[', '\\'];

// What a `.dockerignore` keeps out of a build's context. BuildKit reads the
// file again in the build, so this only saves sending what it would leave out,
// and a pattern in doubt leaves nothing out.
#[derive(Clone, Default)]
pub(crate) struct DockerIgnore {
    rules: Vec<Rule>,
}

#[derive(Clone)]
struct Rule {
    tokens: Vec<Token>,

    // The parts before the first with a wildcard; whatever the rule matches is
    // at or below this path.
    fixed: String,

    // Brings back what a rule before left out.
    keeps: bool,
}

#[derive(Clone)]
enum Token {
    Literal(char),

    // `?`
    One,

    // `[a-z]` or `[^a-z]`
    Class {
        negated: bool,

        ranges: Vec<(char, char)>,
    },

    // `*`, which stays in one part of a path.
    Star,

    // `**` before the rest of a pattern: any number of whole parts.
    Directories,

    // `**` before a name without a wildcard: the path only has to end in it.
    Anything,

    // `**` at the end.
    Rest,
}

impl DockerIgnore {
    pub(crate) fn read(text: &str) -> Self {
        let mut ignore = Self::default();
        for line in text.trim_start_matches(BYTE_ORDER_MARK).lines() {
            if line.starts_with('#') {
                continue;
            }

            let line = line.trim();
            let (keeps, pattern) = match line.strip_prefix('!') {
                Some(pattern) => (true, pattern.trim()),
                None => (false, line),
            };
            if !pattern.is_empty() {
                ignore.add(pattern, keeps);
            }
        }
        ignore
    }

    fn add(&mut self, pattern: &str, keeps: bool) {
        let pattern = clean(pattern);
        match tokens(&pattern) {
            Some(tokens) => self.rules.push(Rule {
                tokens,
                fixed: fixed_part(&pattern),
                keeps,
            }),
            // BuildKit refuses the build for it.
            None if keeps => self.rules.push(Rule {
                tokens: vec![Token::Rest],
                fixed: String::new(),
                keeps,
            }),
            None => {}
        }
    }

    // Leaves the repository itself out, unless a line of the file brings it
    // back.
    pub(crate) fn without_git(mut self) -> Self {
        let own = self.rules.split_off(0);
        self.add(GIT, false);
        self.rules.extend(own);
        self
    }

    // Brings a file back whatever the rules say.
    pub(crate) fn keep(&mut self, path: &str) {
        self.rules.push(Rule {
            tokens: path.chars().map(Token::Literal).collect(),
            fixed: path.to_owned(),
            keeps: true,
        });
    }

    // The last rule that matches the path, or a directory above it, decides.
    pub(crate) fn excludes(&self, path: &str) -> bool {
        self.rules
            .iter()
            .rev()
            .find(|rule| rule.matches(path))
            .is_some_and(|rule| !rule.keeps)
    }

    // Whether a rule may bring back something in the directory.
    pub(crate) fn keeps_below(&self, directory: &str) -> bool {
        self.rules
            .iter()
            .filter(|rule| rule.keeps)
            .any(|rule| is_within(&rule.fixed, directory) || is_within(directory, &rule.fixed))
    }
}

fn is_within(path: &str, directory: &str) -> bool {
    Path::new(path).starts_with(directory)
}

impl Rule {
    fn matches(&self, path: &str) -> bool {
        path.match_indices('/')
            .map(|(end, _)| &path[..end])
            .chain([path])
            .any(|path| matches(&self.tokens, path))
    }
}

// The pattern without `.`, `..`, doubled slashes, and the slashes around it. One
// that leads out of the context keeps its `..`, and matches nothing.
fn clean(pattern: &str) -> String {
    let rooted = pattern.starts_with('/');
    let mut parts = Vec::new();
    for part in Path::new(pattern).components() {
        match part {
            Component::Normal(part) => parts.push(part.to_string_lossy()),
            Component::ParentDir if parts.last().is_some_and(|last| last != PARENT) => {
                parts.pop();
            }
            Component::ParentDir if !rooted => parts.push(PARENT.into()),
            Component::ParentDir
            | Component::RootDir
            | Component::CurDir
            | Component::Prefix(_) => {}
        }
    }
    parts.join("/")
}

fn fixed_part(pattern: &str) -> String {
    let parts: Vec<_> = pattern
        .split('/')
        .take_while(|part| !part.contains(WILDCARDS))
        .collect();
    parts.join("/")
}

// Docker matches such a pattern as text, not as parts of a path.
fn is_suffix(pattern: &str) -> bool {
    pattern
        .strip_prefix("**")
        .is_some_and(|name| !name.starts_with('/') && !name.contains(WILDCARDS))
}

// None for a pattern that Docker refuses.
fn tokens(pattern: &str) -> Option<Vec<Token>> {
    let mut tokens = Vec::new();
    let mut rest = pattern.chars().peekable();
    while let Some(character) = rest.next() {
        tokens.push(match character {
            '*' if rest.next_if_eq(&'*').is_some() => {
                rest.next_if_eq(&'/');
                if rest.peek().is_none() {
                    Token::Rest
                } else if is_suffix(pattern) {
                    Token::Anything
                } else {
                    Token::Directories
                }
            }
            '*' => Token::Star,
            '?' => Token::One,
            '\\' => Token::Literal(rest.next()?),
            '[' => class(&mut rest)?,
            character => Token::Literal(character),
        });
    }
    Some(tokens)
}

fn class(rest: &mut impl Iterator<Item = char>) -> Option<Token> {
    let mut members = Vec::new();
    loop {
        match rest.next()? {
            ']' if !members.is_empty() => break,
            '\\' => members.push(rest.next()?),
            member => members.push(member),
        }
    }

    let negated = members.first() == Some(&'^');
    let mut members = &members[usize::from(negated)..];
    let mut ranges = Vec::new();
    while let Some((&first, after)) = members.split_first() {
        if let ['-', last, after @ ..] = after {
            ranges.push((first, *last));
            members = after;
        } else {
            ranges.push((first, first));
            members = after;
        }
    }
    Some(Token::Class { negated, ranges })
}

fn matches(tokens: &[Token], path: &str) -> bool {
    let Some((token, tokens)) = tokens.split_first() else {
        return path.is_empty();
    };
    let one = |accepts: &dyn Fn(char) -> bool| {
        let mut rest = path.chars();
        rest.next().is_some_and(accepts) && matches(tokens, rest.as_str())
    };
    match token {
        Token::Literal(literal) => one(&|character| character == *literal),
        Token::One => one(&|character| character != '/'),
        Token::Class { negated, ranges } => one(&|character| {
            let found = ranges
                .iter()
                .any(|(first, last)| (*first..=*last).contains(&character));
            found != *negated
        }),
        Token::Star => {
            let end = path.find('/').unwrap_or(path.len());
            path.char_indices()
                .map(|(start, _)| start)
                .take_while(|start| *start < end)
                .chain([end])
                .any(|start| matches(tokens, &path[start..]))
        }
        Token::Directories => {
            matches(tokens, path)
                || path
                    .match_indices('/')
                    .any(|(end, _)| matches(tokens, &path[end + 1..]))
        }
        Token::Anything => path
            .char_indices()
            .any(|(start, _)| matches(tokens, &path[start..])),
        Token::Rest => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The examples in Docker's reference, and the cases in which Git's rules
    // differ.
    #[test]
    fn test_a_file_that_docker_sends_is_never_left_out() {
        let cases: &[(&str, &[&str], &[&str])] = &[
            (
                "# comment\n*/temp*\n*/*/temp*\ntemp?\n",
                &[
                    "some/temporary.txt",
                    "some/dir/temporary.txt",
                    "tempa",
                    "tempb/file",
                ],
                &["temporary.txt", "a/b/c/temp", "temp", "# comment"],
            ),
            ("**/*.go", &["main.go", "a/b/main.go"], &["main.gob"]),
            (
                "*.md\n!README.md",
                &["NOTES.md"],
                &["README.md", "docs/NOTES.md"],
            ),
            (
                "*.md\n!README*.md\nREADME-secret.md",
                &["NOTES.md", "README-secret.md"],
                &["README.md", "README-public.md"],
            ),
            (
                "*.md\nREADME-secret.md\n!README*.md",
                &["NOTES.md"],
                &["README-secret.md"],
            ),
            ("build", &["build", "build/app"], &["src/build", "builder"]),
            (
                "/foo/bar/",
                &["foo/bar", "foo/bar/x"],
                &["foo", "x/foo/bar"],
            ),
            (
                "*\n!src/**/keep\n!Cargo.toml",
                &["a", "src/x"],
                &["src/a/b/keep", "Cargo.toml"],
            ),
            (
                "node_modules\n!node_modules/kept",
                &["node_modules/x"],
                &["node_modules/kept/y"],
            ),
            (
                "logs/[a-c].[^x]\nx\\*",
                &["logs/b.t", "x*"],
                &["logs/d.t", "logs/b.x", "xy"],
            ),
            (
                "a/**\n**foo\n**/bar",
                &["a/b", "foo", "x/foo", "xfoo", "x/bar"],
                &["a", "xbar", "food"],
            ),
            ("../foo\n/../baz", &["baz"], &["foo"]),
            ("[broken\n*\n![broken", &[], &["anything"]),
        ];
        for (text, left_out, sent) in cases {
            let ignore = DockerIgnore::read(text);
            for path in *left_out {
                assert!(ignore.excludes(path), "{text:?} sends {path}");
            }
            for path in *sent {
                assert!(!ignore.excludes(path), "{text:?} leaves out {path}");
            }
        }
    }

    #[test]
    fn test_a_directory_is_searched_if_a_rule_may_bring_something_back() {
        let mut ignore = DockerIgnore::read("*\n!src/*/keep").without_git();
        ignore.keep("deploy/Dockerfile");
        assert!(ignore.keeps_below("src"));
        assert!(ignore.keeps_below("src/a"));
        assert!(ignore.keeps_below("deploy"));
        assert!(!ignore.keeps_below("target"));
        assert!(!ignore.excludes("deploy/Dockerfile"));
        assert!(ignore.excludes(".git/config"));
        assert!(!DockerIgnore::read("!.git").without_git().excludes(".git"));
    }
}
