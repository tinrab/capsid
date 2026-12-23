use std::{iter::Peekable, mem, str::Chars};

use capsid_error::{Error, Result};

// One simple command of a shell script: its words, without redirections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Command {
    pub(crate) line: usize,

    pub(crate) words: Vec<Word>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Word(pub(crate) Vec<Part>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Part {
    Text(String),

    Variable(String),

    // What only a run knows, such as the output of `$(...)`.
    Output,
}

impl Word {
    pub(crate) fn text(&self) -> Option<&str> {
        match self.0.as_slice() {
            [Part::Text(text)] => Some(text),
            _ => None,
        }
    }

    fn push(&mut self, character: char) {
        if let Some(Part::Text(text)) = self.0.last_mut() {
            text.push(character);
        } else {
            self.0.push(Part::Text(character.to_string()));
        }
    }
}

// Where the shell would wait for more: a quote or a parenthesis that is
// never closed.
fn unclosed(line: usize) -> Error {
    Error::invalid(format!(
        "line {line} opens a quote or a parenthesis that nothing closes"
    ))
}

struct HereDocument {
    end: String,

    strips_tabs: bool,
}

struct Shell<'a> {
    rest: Peekable<Chars<'a>>,

    line: usize,

    commands: Vec<Command>,

    documents: Vec<HereDocument>,
}

// The simple commands of a script, those inside `$(...)` and `(...)` too,
// with `line` as the number of its first line.
pub(crate) fn commands(script: &str, line: usize) -> Result<Vec<Command>> {
    let mut shell = Shell {
        rest: script.chars().peekable(),
        line,
        commands: Vec::new(),
        documents: Vec::new(),
    };
    shell.list(false)?;
    shell.commands.sort_by_key(|command| command.line);
    Ok(shell.commands)
}

impl Shell<'_> {
    fn next(&mut self) -> Option<char> {
        let character = self.rest.next();
        if character == Some('\n') {
            self.line += 1;
        }
        character
    }

    fn eat(&mut self, character: char) -> bool {
        if self.rest.peek() == Some(&character) {
            self.next();
            return true;
        }
        false
    }

    // Reads commands up to the end, or to the parenthesis that closes them.
    fn list(&mut self, nested: bool) -> Result<()> {
        let start = self.line;
        let mut words = Vec::new();
        let mut line = self.line;
        while let Some(&character) = self.rest.peek() {
            if words.is_empty() {
                line = self.line;
            }
            match character {
                ' ' | '\t' => {
                    self.next();
                }
                '#' => self.comment(),
                '\n' => {
                    self.finish(line, &mut words);
                    self.next();
                    self.skip_documents();
                }
                ';' | '|' | '&' => {
                    self.next();
                    // `&>` redirects both streams.
                    if character != '&' || self.rest.peek() != Some(&'>') {
                        self.finish(line, &mut words);
                    }
                }
                '(' => {
                    self.next();
                    self.finish(line, &mut words);
                    self.list(true)?;
                }
                ')' => {
                    self.next();
                    self.finish(line, &mut words);
                    if nested {
                        return Ok(());
                    }
                }
                '<' | '>' => self.redirection()?,
                _ => {
                    let word = self.word()?;
                    let is_descriptor = word
                        .text()
                        .is_some_and(|text| text.bytes().all(|byte| byte.is_ascii_digit()))
                        && matches!(self.rest.peek(), Some('<' | '>'));
                    if !is_descriptor && !word.0.is_empty() {
                        words.push(word);
                    }
                }
            }
        }
        self.finish(line, &mut words);
        if nested {
            return Err(unclosed(start));
        }
        Ok(())
    }

    fn finish(&mut self, line: usize, words: &mut Vec<Word>) {
        if !words.is_empty() {
            self.commands.push(Command {
                line,
                words: mem::take(words),
            });
        }
    }

    fn comment(&mut self) {
        while self.rest.peek().is_some_and(|character| *character != '\n') {
            self.next();
        }
    }

    // Skips the operator of a redirection and the file it names.
    fn redirection(&mut self) -> Result<()> {
        let mut operator = String::new();
        while let Some(&character @ ('<' | '>' | '&' | '|')) = self.rest.peek() {
            operator.push(character);
            self.next();
        }
        if self.eat('(') {
            return self.list(true);
        }

        let is_document = operator == "<<";
        let strips_tabs = is_document && self.eat('-');
        while matches!(self.rest.peek(), Some(' ' | '\t')) {
            self.next();
        }
        let word = self.word()?;
        if is_document && let Some(end) = word.text() {
            self.documents.push(HereDocument {
                end: end.to_owned(),
                strips_tabs,
            });
        }
        Ok(())
    }

    fn skip_documents(&mut self) {
        for document in mem::take(&mut self.documents) {
            while self.rest.peek().is_some() {
                let mut line = String::new();
                while let Some(character) = self.next() {
                    if character == '\n' {
                        break;
                    }
                    line.push(character);
                }
                let text = if document.strips_tabs {
                    line.trim_start_matches('\t')
                } else {
                    &line
                };
                if text == document.end {
                    break;
                }
            }
        }
    }

    fn word(&mut self) -> Result<Word> {
        let mut word = Word::default();
        while let Some(&character) = self.rest.peek() {
            match character {
                ' ' | '\t' | '\n' | ';' | '|' | '&' | '(' | ')' | '<' | '>' => break,
                '\\' => {
                    self.next();
                    if let Some(escaped) = self.next()
                        && escaped != '\n'
                    {
                        word.push(escaped);
                    }
                }
                '\'' => {
                    self.next();
                    self.quoted('\'', &mut word)?;
                }
                '"' => {
                    self.next();
                    self.quoted('"', &mut word)?;
                }
                '$' => {
                    self.next();
                    self.expansion(&mut word)?;
                }
                _ => {
                    self.next();
                    word.push(character);
                }
            }
        }
        Ok(word)
    }

    fn quoted(&mut self, quote: char, word: &mut Word) -> Result<()> {
        let line = self.line;
        if word.0.is_empty() {
            word.0.push(Part::Text(String::new()));
        }

        while let Some(character) = self.next() {
            match character {
                _ if character == quote => return Ok(()),
                '\\' if quote == '"' => match self.next() {
                    Some('\n') | None => {}
                    Some(escaped) => {
                        if !matches!(escaped, '"' | '$' | '`' | '\\') {
                            word.push('\\');
                        }
                        word.push(escaped);
                    }
                },
                '$' if quote == '"' => self.expansion(word)?,
                _ => word.push(character),
            }
        }
        Err(unclosed(line))
    }

    // What follows a `$`.
    fn expansion(&mut self, word: &mut Word) -> Result<()> {
        match self.rest.peek().copied() {
            Some('(') => {
                self.next();
                self.list(true)?;
                word.0.push(Part::Output);
            }
            Some('{') => {
                let line = self.line;
                self.next();
                let name = self.name();
                while !self.eat('}') {
                    if self.next().is_none() {
                        return Err(unclosed(line));
                    }
                }
                word.0.push(Part::Variable(name));
            }
            Some('?' | '!' | '@' | '*' | '#' | '0'..='9') => {
                self.next();
                word.0.push(Part::Output);
            }
            Some(character) if is_name(character) => {
                let name = self.name();
                word.0.push(Part::Variable(name));
            }
            _ => word.push('$'),
        }
        Ok(())
    }

    fn name(&mut self) -> String {
        let mut name = String::new();
        while let Some(&character) = self.rest.peek()
            && is_name(character)
        {
            name.push(character);
            self.next();
        }
        name
    }
}

fn is_name(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    fn shown(script: &str) -> Result<Vec<String>> {
        let commands = commands(script, 1)?;
        Ok(commands
            .iter()
            .map(|command| {
                let words: Vec<String> = command
                    .words
                    .iter()
                    .map(|word| {
                        word.0
                            .iter()
                            .map(|part| match part {
                                Part::Text(text) => text.clone(),
                                Part::Variable(name) => format!("${name}"),
                                Part::Output => "$()".to_owned(),
                            })
                            .collect()
                    })
                    .collect();
                format!("{} {}", command.line, words.join("·"))
            })
            .collect())
    }

    #[test]
    fn test_quotes_and_continued_lines_make_one_command() -> Result {
        assert_eq!(
            shown("a 'b\nc' \"d \\\"$E\\\" \\n\" \\\n  --f=g\\ h\ni")?,
            ["1 a·b\nc·d \"$E\" \\n·--f=g h", "4 i"]
        );
        assert!(commands("a 'b", 3).is_err_and(|error| error.to_string().starts_with("line 3 ")));
        Ok(())
    }

    #[test]
    fn test_redirections_and_comments_are_no_words() -> Result {
        assert_eq!(
            shown("a x2 2> err >out 2>&1 &> all < in # b\n# c\nd#e <<<word")?,
            ["1 a·x2", "3 d#e"]
        );
        Ok(())
    }

    #[test]
    fn test_here_documents_are_skipped() -> Result {
        assert_eq!(
            shown("a <<'EOF' | b\nit's c\nEOF\nd <<-END\n\te\n\tEND\nf")?,
            ["1 a", "1 b", "4 d", "7 f"]
        );
        Ok(())
    }

    #[test]
    fn test_commands_in_substitutions_and_lists_are_found() -> Result {
        assert_eq!(
            shown("A=$(b \"$(c d)\") && ( e; f ) || g ${H:-i} $? \"$(\nj)\"")?,
            [
                "1 c·d",
                "1 b·$()",
                "1 A=$()",
                "1 e",
                "1 f",
                "1 g·$H·$()·$()",
                "2 j"
            ]
        );
        Ok(())
    }
}
