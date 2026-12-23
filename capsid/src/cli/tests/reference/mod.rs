mod groups;
mod markdown;

use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    error::Error as _,
    fmt::Write as _,
    fs,
    path::Path,
};

use capsid_core::testing::Result;
use clap::{Arg, ArgAction, Command, CommandFactory, builder::StyledStr, error::ErrorKind};

use self::{
    groups::{COMMON_OPTIONS, GROUPS, INDEX},
    markdown::{Table, code, escape, list, sentence},
};
use crate::cli::Cli;

const FOLDER: &str = "../www/docs/content/docs/reference/cli";

const ROUTE: &str = "/docs/reference/cli";

const WRITE: &str = "CAPSID_WRITE_DOCS";

// More names than this make a table too wide to read, so they go below it.
const MAX_LISTED: usize = 8;

#[test]
fn test_command_reference_matches_the_commands() -> Result {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join(FOLDER);
    let pages = pages();
    if env::var_os(WRITE).is_some() {
        fs::create_dir_all(&folder)?;
        for file in written(&folder)? {
            if !pages.contains_key(&file) {
                fs::remove_file(folder.join(file))?;
            }
        }

        for (file, text) in &pages {
            fs::write(folder.join(file), text)?;
        }
        return Ok(());
    }

    let mut problems = Vec::new();
    for file in written(&folder)? {
        if !pages.contains_key(&file) {
            problems.push(format!("{file} belongs to no group of commands"));
        }
    }

    for (file, text) in &pages {
        match fs::read_to_string(folder.join(file)) {
            Ok(kept) => problems.extend(difference(file, &kept, text)),
            Err(error) => problems.push(format!("{file}: {error}")),
        }
    }
    assert!(
        problems.is_empty(),
        "the command reference in www/docs/content/docs/reference/cli isn't what the commands say; run `just docs-cli` and commit the result:\n{}",
        problems.join("\n")
    );
    Ok(())
}

#[test]
fn test_every_command_is_in_one_group() {
    let root = Cli::command();
    let shown: BTreeSet<&str> = visible(&root).map(Command::get_name).collect();
    let mut grouped = BTreeSet::new();
    for name in GROUPS.iter().flat_map(|group| group.commands) {
        assert!(
            grouped.insert(*name),
            "`capsid {name}` is in two groups of cli/tests/reference/groups.rs"
        );
    }
    let missing: Vec<_> = shown.difference(&grouped).collect();
    let unknown: Vec<_> = grouped.difference(&shown).collect();
    assert!(
        missing.is_empty(),
        "add these commands to a group in cli/tests/reference/groups.rs: {missing:?}"
    );
    assert!(
        unknown.is_empty(),
        "cli/tests/reference/groups.rs names commands that don't exist or are hidden: {unknown:?}"
    );
}

fn written(folder: &Path) -> Result<Vec<String>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(folder)? {
        files.push(entry?.file_name().to_string_lossy().into_owned());
    }
    files.sort();
    Ok(files)
}

fn difference(file: &str, kept: &str, text: &str) -> Option<String> {
    if kept == text {
        return None;
    }

    let line = kept
        .lines()
        .zip(text.lines())
        .take_while(|(kept, text)| kept == text)
        .count();
    Some(format!(
        "{file}:{}\n  has  {}\n  want {}",
        line + 1,
        kept.lines().nth(line).unwrap_or("the end of the file"),
        text.lines().nth(line).unwrap_or("the end of the file"),
    ))
}

fn pages() -> BTreeMap<String, String> {
    let mut root = Cli::command();
    root.build();
    let mut pages = BTreeMap::from([
        ("index.mdx".to_owned(), index(&root)),
        ("meta.json".to_owned(), meta()),
    ]);
    for group in GROUPS {
        let mut page = format!(
            "---\ntitle: {}\ndescription: {}\n---\n\n{}\n",
            group.title, group.description, group.intro
        );
        for name in group.commands {
            if let Some(command) = root.find_subcommand(name) {
                describe(&mut page, command, &format!("capsid {name}"), 2);
            }
        }
        pages.insert(format!("{}.mdx", group.file), page);
    }
    pages
}

fn meta() -> String {
    let mut text = "{\n  \"title\": \"Commands\",\n  \"pages\": [\n    \"index\"".to_owned();
    for group in GROUPS {
        write!(text, ",\n    \"{}\"", group.file).expect("a string takes any text");
    }
    text.push_str("\n  ]\n}\n");
    text
}

fn index(root: &Command) -> String {
    let own: Vec<&Arg> = root
        .get_arguments()
        .filter(|argument| !argument.is_hide_set())
        .collect();
    let mut page = INDEX.to_owned();
    page.push_str("\n## Options of every command\n\n");
    options(&mut page, root, &own);
    page.push_str(COMMON_OPTIONS);
    for group in GROUPS {
        write!(page, "\n## {}\n\n", group.title).expect("a string takes any text");
        let mut table = Table::new(["Command", "What it does"]);
        for name in group.commands {
            if let Some(command) = root.find_subcommand(name) {
                rows(&mut table, command, &format!("capsid {name}"), group.file);
            }
        }
        page.push_str(&table.render());
    }
    page
}

fn rows(table: &mut Table, command: &Command, path: &str, file: &str) {
    table.row([
        format!("[`{path}`]({ROUTE}/{file}#{})", path.replace(' ', "-")),
        escape(&about(command)),
    ]);
    for sub in visible(command) {
        rows(table, sub, &format!("{path} {}", sub.get_name()), file);
    }
}

fn visible(command: &Command) -> impl Iterator<Item = &Command> {
    command
        .get_subcommands()
        .filter(|sub| !sub.is_hide_set() && sub.get_name() != "help")
}

// The help and version options that clap adds itself.
fn is_built_in(argument: &Arg) -> bool {
    matches!(
        argument.get_action(),
        ArgAction::Help | ArgAction::HelpShort | ArgAction::HelpLong | ArgAction::Version
    )
}

fn about(command: &Command) -> String {
    plain(command.get_about())
}

fn plain(text: Option<&StyledStr>) -> String {
    text.map(ToString::to_string).unwrap_or_default()
}

fn describe(page: &mut String, command: &Command, path: &str, level: usize) {
    write!(
        page,
        "\n{} {path}\n\n{}\n",
        "#".repeat(level),
        sentence(&about(command))
    )
    .expect("a string takes any text");

    let own: Vec<&Arg> = command
        .get_arguments()
        .filter(|argument| {
            !argument.is_hide_set() && !is_built_in(argument) && !inherited(argument, path)
        })
        .collect();
    let has_children = visible(command).next().is_some();
    if !has_children || !command.is_subcommand_required_set() {
        let usage = command.clone().render_usage().to_string();
        page.push_str("\n```txt\n");
        for line in usage.trim_start_matches("Usage:").lines() {
            writeln!(page, "{}", line.trim()).expect("a string takes any text");
        }
        page.push_str("```\n");
    }

    let (positional, named): (Vec<&Arg>, Vec<&Arg>) = own
        .into_iter()
        .partition(|argument| argument.is_positional());
    arguments(page, command, &positional);
    if !named.is_empty() {
        page.push_str(if has_children {
            "\nThese options work with each of its subcommands.\n\n"
        } else {
            "\n"
        });
        options(page, command, &named);
    }

    for sub in visible(command) {
        describe(page, sub, &format!("{path} {}", sub.get_name()), level + 1);
    }
}

// Whether a command above this one declares the option.
fn inherited(argument: &Arg, path: &str) -> bool {
    if !argument.is_global_set() {
        return false;
    }

    let mut above = Cli::command();
    let mut names = path.split(' ').skip(1).peekable();
    loop {
        if above
            .get_arguments()
            .any(|other| other.get_id() == argument.get_id())
        {
            return names.peek().is_some();
        }

        let Some(next) = names
            .next()
            .and_then(|name| above.find_subcommand(name).cloned())
        else {
            return false;
        };
        above = next;
    }
}

fn arguments(page: &mut String, command: &Command, positional: &[&Arg]) {
    let mut table = Table::new(["Argument", "Default", "Values", "Meaning"]);
    for (index, argument) in positional.iter().enumerate() {
        let values = if index == 0 {
            values(command, argument)
        } else {
            String::new()
        };
        table.row([
            code(&value_name(argument)),
            default(argument),
            values,
            escape(&plain(argument.get_help())),
        ]);
    }

    // The usage line has the names and says which are required.
    if table.has_text(2) || table.has_text(3) {
        page.push('\n');
        page.push_str(&table.render());
    }
}

fn options(page: &mut String, command: &Command, named: &[&Arg]) {
    let mut table = Table::new(["Option", "Default", "Values", "Meaning"]);
    let mut long = Vec::new();
    for argument in named {
        let mut values = values(command, argument);
        if values.matches(", ").count() >= MAX_LISTED {
            long.push(format!("{} takes these names: {values}.", flag(argument)));
            values.clear();
        }
        table.row([
            option(argument),
            default(argument),
            values,
            escape(&plain(argument.get_help())),
        ]);
    }
    page.push_str(&table.render());

    let mut rules = rules(command, named);
    rules.extend(long);
    if !rules.is_empty() {
        page.push_str("\n**Rules**\n\n");
        for rule in rules {
            writeln!(page, "- {rule}").expect("a string takes any text");
        }
    }
}

fn takes_value(argument: &Arg) -> bool {
    matches!(argument.get_action(), ArgAction::Set | ArgAction::Append)
}

fn value_name(argument: &Arg) -> String {
    let names = argument
        .get_value_names()
        .map(|names| {
            names
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|names| !names.is_empty())
        .unwrap_or_else(|| argument.get_id().as_str().to_uppercase());
    let repeats = argument
        .get_num_args()
        .is_some_and(|count| count.max_values() > 1);
    if argument.is_positional() && repeats {
        format!("{names}...")
    } else {
        names
    }
}

fn option(argument: &Arg) -> String {
    let short = argument.get_short().map(|short| format!("-{short}"));
    let long = argument.get_long().map(|long| format!("--{long}"));
    let mut names: Vec<String> = short.into_iter().chain(long).collect();
    if takes_value(argument)
        && let Some(last) = names.last_mut()
    {
        let optional = argument
            .get_num_args()
            .is_some_and(|count| count.min_values() == 0);
        *last = if optional {
            format!("{last}[={}]", value_name(argument))
        } else {
            format!("{last} {}", value_name(argument))
        };
    }
    names
        .iter()
        .map(|name| code(name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn default(argument: &Arg) -> String {
    let written = argument
        .get_default_values()
        .iter()
        .map(|value| value.to_string_lossy())
        .collect::<Vec<_>>()
        .join(",");
    let written = (takes_value(argument) && !written.is_empty()).then(|| code(&written));
    let variable = argument
        .get_env()
        .map(|name| code(&format!("${}", name.to_string_lossy())));
    match (variable, written) {
        (Some(variable), Some(written)) => format!("{variable}, then {written}"),
        (Some(variable), None) => variable,
        (None, Some(written)) => written,
        (None, None) if argument.is_required_set() => "required".to_owned(),
        // The help names a default that the command fills in itself.
        (None, None) if plain(argument.get_help()).contains(" by default") => String::new(),
        (None, None) => "none".to_owned(),
    }
}

// What the option accepts, as its own parser says when it refuses a value: the
// names of an enum, or the bounds of a number.
fn values(command: &Command, argument: &Arg) -> String {
    if !takes_value(argument) {
        return String::new();
    }

    let possible = argument.get_possible_values();
    if !possible.is_empty() {
        return list(possible.iter().map(|value| value.get_name()));
    }

    for probe in ["?", "0", "9223372036854775807", "-9223372036854775808"] {
        let Some(refusal) = refusal(command, argument, probe) else {
            continue;
        };
        if let Some((_, names)) = refusal.split_once("; expected ") {
            return list(names.split(", "));
        }

        if refusal.contains("non-zero") {
            return "1 or more".to_owned();
        }

        if let Some((_, range)) = refusal.split_once(" is not in ")
            && let Some((start, end)) = range.split_once("..=")
        {
            // A type's own range is no limit.
            if ["255", "65535", "4294967295"].contains(&end) && start.len() == 1 {
                return String::new();
            }
            return format!("{start} to {end}");
        }
    }
    String::new()
}

fn refusal(command: &Command, argument: &Arg, value: &str) -> Option<String> {
    let given = match (argument.get_long(), argument.get_short()) {
        (Some(long), _) => format!("--{long}={value}"),
        (None, Some(short)) => format!("-{short}{value}"),
        (None, None) => value.to_owned(),
    };
    let error = command
        .clone()
        .no_binary_name(true)
        .try_get_matches_from([given])
        .err()
        .filter(|error| error.kind() == ErrorKind::ValueValidation)?;
    error.source().map(ToString::to_string)
}

fn rules(command: &Command, named: &[&Arg]) -> Vec<String> {
    let mut rules = Vec::new();
    for group in command.get_groups() {
        let members: Vec<String> = named
            .iter()
            .filter(|argument| group.get_args().any(|id| id == argument.get_id()))
            .map(|argument| flag(argument))
            .collect();
        if group.is_required_set() && members.len() > 1 {
            rules.push(format!("One of {} is required.", join(&members, "or")));
        }
    }

    let excluded = |argument: &Arg| -> BTreeSet<String> {
        command
            .get_arg_conflicts_with(argument)
            .iter()
            .map(|other| other.get_id().to_string())
            .collect()
    };
    let conflicts: Vec<BTreeSet<String>> = named.iter().map(|one| excluded(one)).collect();
    for (index, argument) in named.iter().enumerate() {
        let others: Vec<String> = named
            .iter()
            .enumerate()
            .skip(index + 1)
            .filter(|(at, other)| {
                conflicts[index].contains(other.get_id().as_str())
                    || conflicts[*at].contains(argument.get_id().as_str())
            })
            .map(|(_, other)| flag(other))
            .collect();
        if !others.is_empty() {
            rules.push(format!(
                "{} can't be used with {}.",
                flag(argument),
                join(&others, "or")
            ));
        }
    }
    rules
}

fn flag(argument: &Arg) -> String {
    match (argument.get_long(), argument.get_short()) {
        (Some(long), _) => format!("`--{long}`"),
        (None, Some(short)) => format!("`-{short}`"),
        (None, None) => code(&value_name(argument)),
    }
}

fn join(items: &[String], word: &str) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [one, other] => format!("{one} {word} {other}"),
        [first @ .., last] => format!("{}, {word} {last}", first.join(", ")),
    }
}
