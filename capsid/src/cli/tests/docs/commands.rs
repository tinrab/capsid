use std::collections::BTreeMap;

use capsid_core::testing::Result;
use clap::{
    Command, CommandFactory, FromArgMatches,
    error::{ContextKind, ContextValue, ErrorKind},
};

use super::{
    pages::{self, Page},
    shell::{self, Part, Word},
};
use crate::cli::Cli;

// What a placeholder such as `NODE`, or a variable the page doesn't set, may
// stand for; the first that the option takes is used.
const VALUES: [&str; 11] = [
    "name",
    "0191f0a0-7000-7000-8000-000000000001",
    "1",
    "1m",
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "https://name.example",
    "10.0.0.1:443",
    "a.example",
    "/name",
    "0191f0a0-7000-7000-8000-000000000001:1",
];

const KEYWORDS: [&str; 12] = [
    "do", "then", "else", "if", "elif", "while", "until", "!", "{", "time", "exec", "nohup",
];

// A command in a sentence may leave out what it doesn't talk about.
const UNFINISHED: [ErrorKind; 3] = [
    ErrorKind::MissingRequiredArgument,
    ErrorKind::MissingSubcommand,
    ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand,
];

type Variables = BTreeMap<String, String>;

#[test]
fn test_the_commands_of_the_pages_parse() -> Result {
    let mut checker = Checker::new();
    let mut problems = Vec::new();
    let mut checked = 0;
    for page in pages::all()? {
        let (mut commands, broken) = scripts(&page);
        problems.extend(broken);
        commands.extend(sentences(&page));
        let variables = assignments(&page);
        checked += commands.len();
        for command in commands {
            if let Some(problem) = checker.problem(&command, &variables) {
                problems.push(format!("{}:{}: {problem}", page.name, command.line));
            }
        }
    }
    assert!(checked > 0, "the pages have no commands");
    assert!(
        problems.is_empty(),
        "{} of the {checked} commands in www/docs/content/docs don't parse:\n{}",
        problems.len(),
        problems.join("\n")
    );
    Ok(())
}

struct Example {
    line: usize,

    words: Vec<Word>,

    // In a sentence, or with an ellipsis for the rest.
    is_part: bool,
}

impl Example {
    fn new(line: usize, words: Vec<Word>, in_sentence: bool) -> Self {
        let count = words.len();
        let words: Vec<Word> = words
            .into_iter()
            .filter(|word| !matches!(word.text(), Some("…" | "...")))
            .collect();
        Self {
            line,
            is_part: in_sentence || words.len() < count,
            words,
        }
    }
}

// The commands of a page's `sh` blocks, and the blocks no shell would read.
fn scripts(page: &Page) -> (Vec<Example>, Vec<String>) {
    let mut examples = Vec::new();
    let mut broken = Vec::new();
    for block in page.blocks.iter().filter(|block| block.language == "sh") {
        match shell::commands(&block.code, block.line) {
            Ok(commands) => examples.extend(commands.into_iter().filter_map(|command| {
                Some(Example::new(command.line, capsid(command.words)?, false))
            })),
            Err(error) => broken.push(format!("{}:{}: {error}", page.name, block.line)),
        }
    }
    (examples, broken)
}

fn sentences(page: &Page) -> Vec<Example> {
    let mut examples = Vec::new();
    for span in &page.spans {
        if !span.code.starts_with("capsid ") && !span.code.starts_with("sudo capsid ") {
            continue;
        }

        for form in forms(&span.code) {
            let Ok(commands) = shell::commands(&form, span.line) else {
                continue;
            };
            examples.extend(
                commands
                    .into_iter()
                    .filter_map(|command| capsid(command.words))
                    // `capsid COMMAND --help` is about every command.
                    .filter(|words| {
                        words
                            .get(1)
                            .and_then(Word::text)
                            .is_some_and(|word| fill(word, "") == word)
                    })
                    .map(|words| Example::new(span.line, words, true)),
            );
        }
    }
    examples
}

// The commands that a synopsis such as `capsid key create|ls [NAME]` stands
// for, with what is optional.
fn forms(code: &str) -> Vec<String> {
    let code = code.replace(['[', ']'], "");
    let choice = code.split(' ').find(|word| {
        word.contains('|')
            && word
                .split('|')
                .all(|name| !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_graphic()))
    });
    match choice {
        Some(choice) => choice
            .split('|')
            .map(|name| code.replacen(choice, name, 1))
            .collect(),
        None => vec![code],
    }
}

// The words from `capsid` on, if that is what a simple command runs, here or
// over ssh.
fn capsid(words: Vec<Word>) -> Option<Vec<Word>> {
    let mut words = words.into_iter().peekable();
    while let Some(word) = words.next() {
        let is_assignment = assignment(&word).is_some();
        let text = word.text().unwrap_or_default();
        match text {
            _ if is_assignment || KEYWORDS.contains(&text) => {}
            "sudo" | "env" | "ssh" => {
                while let Some(option) = words.next_if(|word| starts_with(word, "-")) {
                    if matches!(option.text(), Some("-u" | "-i" | "-p" | "-o")) {
                        words.next();
                    }
                }
                if text == "ssh" {
                    words.next();
                }
            }
            "capsid" => return Some([word].into_iter().chain(words).collect()),
            _ if text.ends_with("/capsid") => {
                return Some([word].into_iter().chain(words).collect());
            }
            _ => return None,
        }
    }
    None
}

fn starts_with(word: &Word, start: &str) -> bool {
    matches!(word.0.first(), Some(Part::Text(text)) if text.starts_with(start))
}

// The name in `NAME=value`, with what follows the `=`.
fn assignment(word: &Word) -> Option<(String, Word)> {
    let Some((Part::Text(first), rest)) = word.0.split_first() else {
        return None;
    };
    let (name, value) = first.split_once('=')?;
    let is_name = !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    is_name.then(|| {
        let value = Part::Text(value.to_owned());
        (
            name.to_owned(),
            Word([value].into_iter().chain(rest.iter().cloned()).collect()),
        )
    })
}

// The variables that a page's blocks set.
fn assignments(page: &Page) -> Variables {
    page.blocks
        .iter()
        .filter(|block| block.language == "sh")
        .filter_map(|block| shell::commands(&block.code, block.line).ok())
        .flatten()
        .flat_map(|command| command.words)
        .filter_map(|word| {
            let (name, value) = assignment(&word)?;
            let value = value
                .text()
                .map_or_else(|| VALUES[0].to_owned(), |value| fill(value, VALUES[0]));
            Some((name, value))
        })
        .collect()
}

struct Checker {
    command: Command,
}

impl Checker {
    fn new() -> Self {
        let mut command = Cli::command();
        command.build();
        Self { command }
    }

    fn problem(&mut self, example: &Example, variables: &Variables) -> Option<String> {
        let mut choices = vec![0; example.words.len()];
        let mut first = None;
        let mut exported = Vec::new();
        loop {
            let words: Vec<String> = example
                .words
                .iter()
                .zip(&choices)
                .map(|(word, choice)| written(word, *choice, variables))
                .collect();
            let error = match self
                .command
                .try_get_matches_from_mut(with_options(&words, &exported))
                .and_then(|matches| Cli::from_arg_matches(&matches))
            {
                Ok(_) => return None,
                Err(error) => error,
            };
            if !error.use_stderr() || example.is_part && is_unfinished(&error) {
                return None;
            }

            // An option may come from a variable that the page exports.
            if let Some(option) = self.exported(&error, variables)
                && !exported.contains(&option)
            {
                exported.push(option);
                continue;
            }

            let refused =
                refused_word(&error, &words).filter(|index| is_open(&example.words[*index]));
            match refused {
                Some(index) if choices[index] < VALUES.len() => {
                    first.get_or_insert_with(|| shown(example, &error));
                    choices[index] += 1;
                }
                Some(_) => return first,
                None => return Some(shown(example, &error)),
            }
        }
    }

    fn exported(&self, error: &clap::Error, variables: &Variables) -> Option<String> {
        let Some(ContextValue::Strings(missing)) = error.get(ContextKind::InvalidArg) else {
            return None;
        };
        let flags: Vec<&str> = missing
            .iter()
            .filter_map(|argument| argument.split([' ', '=']).next()?.strip_prefix("--"))
            .collect();
        let mut commands = vec![&self.command];
        while let Some(command) = commands.pop() {
            for argument in command.get_arguments() {
                let Some(flag) = argument.get_long().filter(|flag| flags.contains(flag)) else {
                    continue;
                };
                let variable = argument.get_env().and_then(|name| name.to_str());
                if let Some(value) = variable.and_then(|name| variables.get(name)) {
                    return Some(format!("--{flag}={value}"));
                }
            }
            commands.extend(command.get_subcommands());
        }
        None
    }
}

fn with_options(words: &[String], options: &[String]) -> Vec<String> {
    let end = words
        .iter()
        .position(|word| word == "--")
        .unwrap_or(words.len());
    let (before, after) = words.split_at(end);
    [before, options, after].concat()
}

// The word whose value was refused.
fn refused_word(error: &clap::Error, words: &[String]) -> Option<usize> {
    let value = invalid_value(error)?;
    let flag = match error.get(ContextKind::InvalidArg) {
        Some(ContextValue::String(argument)) => argument
            .split([' ', '='])
            .next()
            .filter(|flag| flag.starts_with('-')),
        _ => None,
    };
    let follows_option =
        |index: usize| index > 0 && words[index - 1].starts_with('-') && words[index - 1] != "--";
    let is_named = |index: &usize| match flag {
        Some(flag) => {
            words[*index] == format!("{flag}={value}")
                || words[*index] == value && words[*index - 1] == flag
        }
        None => words[*index] == value && !follows_option(*index),
    };
    let holds = |index: &usize| words[*index].contains(value);
    (1..words.len())
        .find(is_named)
        .or_else(|| (1..words.len()).find(holds))
}

fn shown(example: &Example, error: &clap::Error) -> String {
    let words: Vec<String> = example
        .words
        .iter()
        .map(|word| {
            word.0
                .iter()
                .map(|part| match part {
                    Part::Text(text) => text.clone(),
                    Part::Variable(name) => format!("${name}"),
                    Part::Output => "$(...)".to_owned(),
                })
                .collect()
        })
        .collect();
    let text = error.render().to_string();
    let reason: Vec<&str> = text
        .lines()
        .map(str::trim)
        .take_while(|line| !line.is_empty())
        .collect();
    format!("`{}`: {}", words.join(" "), reason.join(" "))
}

fn invalid_value(error: &clap::Error) -> Option<&str> {
    match error.get(ContextKind::InvalidValue) {
        Some(ContextValue::String(value)) if !value.is_empty() => Some(value),
        _ => None,
    }
}

fn is_unfinished(error: &clap::Error) -> bool {
    UNFINISHED.contains(&error.kind())
        || error.kind() == ErrorKind::InvalidValue && invalid_value(error).is_none()
}

// Whether a reader fills in some of the word.
fn is_open(word: &Word) -> bool {
    word.0.iter().any(|part| match part {
        Part::Text(text) => fill(text, "") != *text,
        Part::Variable(_) | Part::Output => true,
    })
}

// The word as the page has it, or with the value before `choice` for what is
// left open.
fn written(word: &Word, choice: usize, variables: &Variables) -> String {
    let value = choice.checked_sub(1).map(|index| VALUES[index]);
    word.0
        .iter()
        .map(|part| match (part, value) {
            (Part::Text(text), None) => text.clone(),
            (Part::Text(text), Some(value)) => fill(text, value),
            (Part::Variable(name), None) => variables
                .get(name)
                .cloned()
                .unwrap_or_else(|| VALUES[0].to_owned()),
            (Part::Variable(_) | Part::Output, value) => value.unwrap_or(VALUES[0]).to_owned(),
        })
        .collect()
}

// The text with `value` for each word in capitals, or for all of it when it is
// shortened with an ellipsis.
fn fill(text: &str, value: &str) -> String {
    if text.contains('…') || text.contains("...") {
        return value.to_owned();
    }

    let is_word = |character: char| character.is_ascii_alphanumeric() || character == '_';
    let mut filled = String::new();
    let mut rest = text;
    while !rest.is_empty() {
        let end = rest
            .find(|character| !is_word(character))
            .unwrap_or(rest.len());
        let (word, after) = rest.split_at(end);
        let is_placeholder = word.starts_with(|character: char| character.is_ascii_uppercase())
            && !word.contains(|character: char| character.is_ascii_lowercase());
        filled.push_str(match word {
            "REVISION" if word != text => "1",
            _ if is_placeholder => value,
            _ => word,
        });
        let separator = after.chars().next().map_or(0, char::len_utf8);
        filled.push_str(&after[..separator]);
        rest = &after[separator..];
    }
    filled
}

#[test]
fn test_placeholders_are_words_in_capitals() {
    assert_eq!(fill("--from=NODE:CALL_ID/a", "x"), "--from=x:x/a");
    assert_eq!(fill("4b1c…", "x"), "x");
    assert_eq!(fill("GiB-10", "x"), "GiB-10");
    assert_eq!(
        forms("capsid key create|ls [NAME]"),
        ["capsid key create NAME", "capsid key ls NAME"]
    );
}

#[test]
fn test_a_mistake_in_an_example_is_found() -> Result {
    let mut checker = Checker::new();
    let mut problem = |script: &str, in_sentence| -> Result<Option<String>> {
        let words = shell::commands(script, 1)?
            .into_iter()
            .find_map(|command| capsid(command.words))
            .ok_or("not capsid")?;
        let example = Example::new(1, words, in_sentence);
        Ok(checker.problem(&example, &Variables::new()))
    };
    assert_eq!(problem("sudo capsid node allow-edge NODE", false)?, None);
    assert_eq!(
        problem("A=1 capsid volume rm \"$(id)\" --yes", false)?,
        None
    );
    assert_eq!(problem("capsid volume rm", true)?, None);
    assert!(problem("capsid volume rm", false)?.is_some());
    assert_eq!(problem("capsid worker --edge [::]:443 …", false)?, None);
    assert!(problem("capsid volume rm --now NAME", true)?.is_some());
    assert!(problem("capsid run --memory-mib big NAME", true)?.is_some());
    Ok(())
}
