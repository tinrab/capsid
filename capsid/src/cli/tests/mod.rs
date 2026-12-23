mod docs;
mod reference;

use std::{iter, time::Duration};

use capsid_core::testing::Result;
use capsid_model::access::DEFAULT_TOKEN_TTL_MS;
use clap::CommandFactory;

use super::*;

#[test]
fn test_command_tree_is_consistent() {
    Cli::command().debug_assert();
}

#[test]
fn test_json_is_found_before_clap_and_not_after_the_separator() {
    let arguments = |line: &str| line.split(' ').map(OsString::from).collect::<Vec<_>>();
    assert!(json_requested(arguments("ps --json --bogus")));
    assert!(json_requested(arguments("--json exec box -- ls")));
    assert!(!json_requested(arguments("exec box -- tool --json")));
    assert!(!json_requested(arguments("ps")));
}

// Clap doesn't refuse a subcommand argument with a global one's ID; the
// two then share one value and fail to downcast when a command runs.
#[test]
fn test_no_argument_reuses_a_global_id() {
    fn walk(command: &clap::Command, globals: &[String], path: &str, clashes: &mut Vec<String>) {
        for argument in command.get_arguments() {
            if globals.iter().any(|id| id == argument.get_id().as_str()) {
                clashes.push(format!("{path} {}", argument.get_id()));
            }
        }
        for sub in command.get_subcommands() {
            walk(sub, globals, &format!("{path} {}", sub.get_name()), clashes);
        }
    }

    let root = Cli::command();
    let globals: Vec<String> = root
        .get_arguments()
        .filter(|argument| argument.is_global_set())
        .map(|argument| argument.get_id().to_string())
        .collect();
    let mut clashes = Vec::new();
    for sub in root.get_subcommands() {
        walk(sub, &globals, sub.get_name(), &mut clashes);
    }
    assert!(clashes.is_empty(), "{clashes:?}");
}

#[test]
fn test_a_token_lasts_as_long_as_the_model_says_by_default() -> Result {
    let cli = Cli::try_parse_from(["capsid", "token", "create", "ci"])?;
    let Commands::Connected(DaemonCommands::Token(token::Command::Create { ttl, .. })) =
        cli.command
    else {
        return Err("`token create` parsed as another command".into());
    };
    assert_eq!(ttl, Duration::from_millis(DEFAULT_TOKEN_TTL_MS));
    Ok(())
}

// Clap checks argument types only when it builds the values.
#[test]
fn test_profile_and_restriction_flags_parse() -> Result {
    for rate in ["5", "none"] {
        Cli::try_parse_from([
            "capsid",
            "profile",
            "put",
            "team",
            "--requests-per-minute",
            rate,
            "--token-requests-per-minute",
            rate,
            "--budget",
            "vcpu_seconds=3600/day:stop",
            "--ceiling",
            "script_cpu_ms=50",
            "--default",
            "script_cpu_ms=10",
        ])?;
    }
    Cli::try_parse_from(["capsid", "profile", "put", "team", "--clear-budgets"])?;
    Cli::try_parse_from([
        "capsid",
        "project",
        "restrict",
        "--vcpus",
        "4",
        "--ceiling",
        "instance_vcpus",
    ])?;
    assert!(
        Cli::try_parse_from(["capsid", "profile", "put", "team", "--ceiling", "cpu=1"]).is_err()
    );
    Cli::try_parse_from(["capsid", "project", "set", "team", "--profile", "pro"])?;
    Cli::try_parse_from(["capsid", "usage", "--since", "2h", "--by", "hour"])?;
    Cli::try_parse_from(["capsid", "usage", "export", "--after", "3600000"])?;
    Ok(())
}

#[test]
fn test_ledger_commands_parse() -> Result {
    for args in [
        &[
            "create",
            "events",
            "--max-size",
            "64MiB",
            "--spread",
            "zone",
        ][..],
        &[
            "append",
            "events",
            "--lines",
            "--expect-next",
            "6",
            "--epoch",
            "2",
        ],
        &["read", "events", "--from", "5", "--limit", "10", "--follow"],
        &["tail", "events", "--linearizable"],
        &["claim", "events", "--expect-next", "9"],
        &["release", "events", "--epoch", "2"],
        &["trim", "events", "--through", "8", "--epoch", "2"],
        &["snapshot", "put", "events", "--index", "8", "state.bin"],
        &[
            "snapshot",
            "get",
            "events",
            "--index",
            "8",
            "-o",
            "state.bin",
        ],
    ] {
        Cli::try_parse_from(
            iter::once("capsid")
                .chain(["ledger"])
                .chain(args.iter().copied()),
        )?;
    }
    assert!(Cli::try_parse_from(["capsid", "ledger", "release", "events"]).is_err());
    assert!(Cli::try_parse_from(["capsid", "ledger", "trim", "events"]).is_err());
    Ok(())
}

#[test]
fn test_a_purge_takes_the_waiting_flags() -> Result {
    Cli::try_parse_from(["capsid", "project", "rm", "team"])?;
    Cli::try_parse_from([
        "capsid", "project", "rm", "team", "--purge", "--yes", "--detach",
    ])?;
    assert!(
        Cli::try_parse_from([
            "capsid",
            "project",
            "rm",
            "team",
            "--purge",
            "--detach",
            "--timeout",
            "10m",
        ])
        .is_err()
    );
    Ok(())
}

#[test]
fn test_nested_project_commands_parse() -> Result {
    for args in [
        &[
            "project",
            "create",
            "x/acme",
            "--kind",
            "customer",
            "--profile",
            "small",
        ][..],
        &["project", "set", "x/acme", "--no-profile", "--kind", "team"],
        &["project", "ls", "--depth", "2"],
        &["profile", "--owner", "x", "put", "small", "--projects", "3"],
        &["profile", "ls", "--owner", "x/acme"],
        &[
            "role",
            "--owner",
            "x",
            "put",
            "reader",
            "--action",
            "instance.read",
        ],
        &["image", "share", "base", "--with", "cluster"],
        &["usage", "--by", "child"],
    ] {
        Cli::try_parse_from(iter::once(&"capsid").chain(args))?;
    }
    assert!(
        Cli::try_parse_from([
            "capsid",
            "project",
            "set",
            "x",
            "--profile",
            "a",
            "--no-profile"
        ])
        .is_err()
    );
    assert!(
        Cli::try_parse_from(["capsid", "image", "share", "base", "--with", "everyone"]).is_err()
    );
    Ok(())
}

#[test]
fn test_host_commands_refuse_a_daemon_selection() -> Result {
    let cli = Cli::try_parse_from(["capsid", "--socket", "/run/api.sock", "version"])?;
    assert!(cli.validate_target().is_err());
    let cli = Cli::try_parse_from(["capsid", "--socket", "/run/api.sock", "node", "inspect"])?;
    assert!(cli.validate_target().is_ok());
    let cli = Cli::try_parse_from(["capsid", "--context", "remote", "daemon"])?;
    assert!(cli.validate_target().is_err());
    let cli = Cli::try_parse_from(["capsid", "ps", "--json"])?;
    assert!(cli.json);
    Ok(())
}
