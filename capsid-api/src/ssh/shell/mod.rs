use std::{collections::BTreeMap, future, sync::Arc};

use capsid_attachment::{
    Channel as GuestChannel,
    selection::{Purpose, Selection},
};
use capsid_core::{Category, ErrorReport};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{RequestId, api::exit_code};
use capsid_protocol::{
    ExecOverrides, ExitOutcome, GuestAction, GuestResult, Signal,
    session::{CHUNK, Event, Input, Options, Size},
};
use russh::{
    Channel, ChannelId, ChannelMsg, Sig,
    server::{Handle, Msg},
};
use russh_sftp::server;
use tokio::io::{ReadHalf, WriteHalf, split};

use crate::{
    attachments,
    sessions::Permit,
    ssh::{Authorized, Gateway, SFTP, connection::SignedIn, sftp::Sftp},
};

// The sandbox user's login shell, or `/bin/sh` when the image's passwd names
// none or lacks the tools to read it, as a login shell.
const LOGIN_SHELL: &str = r#"shell=$( (getent passwd "$(id -un)" | cut -d: -f7) 2>/dev/null ); exec "${shell:-/bin/sh}" -l"#;

// SSH's extended data type for stderr.
const STDERR: u32 = 1;

// What a session channel asked for before its command.
#[derive(Debug, Default, PartialEq, Eq)]
struct Terminal {
    tty: bool,

    size: Option<Size>,

    environment: BTreeMap<String, String>,
}

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Shell,

    Exec(String),
}

// How a command ended, as SSH reports it: a status, or a signal SSH names.
#[derive(Debug, PartialEq, Eq)]
enum Exit {
    Status(u32),

    Signal(i32),
}

fn argv(command: Command) -> Vec<String> {
    let script = match command {
        Command::Shell => LOGIN_SHELL.to_owned(),
        Command::Exec(command) => command,
    };
    vec!["sh".to_owned(), "-c".to_owned(), script]
}

// The variables `sshd` accepts by default.
fn accepts(variable: &str) -> bool {
    variable == "TERM" || variable == "LANG" || variable.starts_with("LC_")
}

fn size(columns: u32, rows: u32) -> Option<Size> {
    let size = Size {
        rows: u16::try_from(rows).ok()?,
        columns: u16::try_from(columns).ok()?,
    };
    size.validate().ok().map(|()| size)
}

fn signal(named: &Sig) -> Option<Signal> {
    let name = match named {
        Sig::HUP => "HUP",
        Sig::INT => "INT",
        Sig::QUIT => "QUIT",
        Sig::ILL => "ILL",
        Sig::ABRT => "ABRT",
        Sig::FPE => "FPE",
        Sig::KILL => "KILL",
        Sig::USR1 => "USR1",
        Sig::SEGV => "SEGV",
        Sig::PIPE => "PIPE",
        Sig::ALRM => "ALRM",
        Sig::TERM => "TERM",
        Sig::Custom(name) => name,
    };
    name.parse().ok()
}

// The signals SSH has a name for.
fn named(signal: i32) -> Option<Sig> {
    Some(match signal {
        1 => Sig::HUP,
        2 => Sig::INT,
        3 => Sig::QUIT,
        4 => Sig::ILL,
        6 => Sig::ABRT,
        8 => Sig::FPE,
        9 => Sig::KILL,
        10 => Sig::USR1,
        11 => Sig::SEGV,
        13 => Sig::PIPE,
        14 => Sig::ALRM,
        15 => Sig::TERM,
        _ => return None,
    })
}

// A Unix exit status is the low byte of the code.
fn status(code: i32) -> Exit {
    Exit::Status(code.to_le_bytes()[0].into())
}

fn exit(outcome: ExitOutcome) -> Exit {
    match outcome {
        ExitOutcome::Code(code) => status(code),
        ExitOutcome::Unhealthy => Exit::Signal(Signal::TERM.number()),
        ExitOutcome::Signal(signal) if named(signal).is_some() => Exit::Signal(signal),
        // A shell's convention for a signal SSH has no name for.
        ExitOutcome::Signal(signal) => status(128_i32.wrapping_add(signal)),
    }
}

// A failure of the gateway's own, on the client's stderr; on a terminal the
// line needs the carriage return that the guest's terminal would add.
fn failure_line(reason: &str, tty: bool) -> Vec<u8> {
    let end = if tty { "\r\n" } else { "\n" };
    format!("capsid: {reason}{end}").into_bytes()
}

// Tells the client why the command failed, and exits with the code the CLI
// gives the same failure.
async fn fail(handle: &Handle, id: ChannelId, tty: bool, error: &Error) -> Exit {
    let line = failure_line(&error.report().to_string(), tty);
    let _ = handle.extended_data(id, STDERR, line).await;
    Exit::Status(exit_code(error.category()).into())
}

// Serves one session channel: it gathers the terminal and environment the
// client asks for, then runs its shell or command in the sandbox.
pub(crate) async fn run(
    mut channel: Channel<Msg>,
    gateway: Arc<Gateway>,
    signed_in: SignedIn,
    handle: Handle,
) {
    let id = channel.id();
    let mut terminal = Terminal::default();
    let command = loop {
        match channel.wait().await {
            Some(ChannelMsg::RequestPty {
                term,
                col_width,
                row_height,
                ..
            }) => {
                terminal.tty = true;
                terminal.size = size(col_width, row_height);
                terminal.environment.insert("TERM".to_owned(), term);
            }
            Some(ChannelMsg::SetEnv {
                variable_name,
                variable_value,
                ..
            }) if accepts(&variable_name) => {
                terminal.environment.insert(variable_name, variable_value);
            }
            Some(ChannelMsg::Exec { command, .. }) => {
                break Command::Exec(String::from_utf8_lossy(&command).into_owned());
            }
            Some(ChannelMsg::RequestShell { .. }) => break Command::Shell,
            Some(ChannelMsg::RequestSubsystem { name, .. }) if name == SFTP => {
                return serve_sftp(channel, &gateway, &signed_in, &handle).await;
            }
            None | Some(ChannelMsg::Close) => return,
            Some(_) => {}
        }
    };
    let tty = terminal.tty;
    let exit = match start(&gateway, &signed_in, terminal, command).await {
        Ok(started) => relay(&mut channel, &handle, started, tty).await,
        Err(error) => Some(fail(&handle, id, tty, &error).await),
    };
    if let Some(exit) = exit {
        finish(&handle, id, exit).await;
    }
}

// Serves the channel's files, or answers as a command that never started.
async fn serve_sftp(
    channel: Channel<Msg>,
    gateway: &Gateway,
    signed_in: &SignedIn,
    handle: &Handle,
) {
    let opened = async {
        let authorized = gateway
            .authorize(&signed_in.presented, &signed_in.login)
            .await?;
        let state = &authorized.state;
        let permit = state.session(&state.session_permits, "SFTP session")?;
        Ok::<_, Error>((authorized, permit))
    };
    match opened.await {
        Ok((authorized, _permit)) => {
            server::run(channel.into_stream(), Sftp::new(authorized)).await;
        }
        Err(error) => {
            let id = channel.id();
            let exit = fail(handle, id, false, &error).await;
            finish(handle, id, exit).await;
        }
    }
}

struct Started {
    guest: GuestChannel,

    // Held while the session runs.
    _permit: Permit,
}

async fn start(
    gateway: &Gateway,
    signed_in: &SignedIn,
    terminal: Terminal,
    command: Command,
) -> Result<Started> {
    let Authorized { state, instance } = gateway
        .authorize(&signed_in.presented, &signed_in.login)
        .await?;
    let permit = state.session(&state.session_permits, "SSH session")?;
    let selection = state
        .attachment_target(instance, None, Purpose::Command)
        .await?;
    let Selection::Worker { target } = &selection else {
        return Err(Error::conflict("the sandbox is not running"));
    };
    let target = target.clone();
    let exec_id = RequestId::new().to_string();
    let action = GuestAction::Exec {
        argv: argv(command),
        overrides: ExecOverrides {
            user: None,
            working_directory: None,
            environment: terminal.environment,
        },
        options: Options {
            tty: terminal.tty,
            stdin: true,
            timeout_ms: None,
        },
        initial_size: terminal.size,
    };
    let started = state
        .guest_result(selection, exec_id.clone(), action)
        .await?;
    match started {
        GuestResult::Exec { .. } => {}
        _ => return Err(Error::unexpected_reply("the sandbox's agent")),
    }

    let guest = attachments::open_session(&state, target, exec_id, 0).await?;
    Ok(Started {
        guest,
        _permit: permit,
    })
}

// Relays the channel to the command until it exits, or `None` when the
// client left first, after sending the command SIGHUP as `sshd` does.
async fn relay(
    channel: &mut Channel<Msg>,
    handle: &Handle,
    started: Started,
    tty: bool,
) -> Option<Exit> {
    let id = channel.id();
    let (mut from_guest, mut to_guest) = split(started.guest);
    tokio::select! {
        exit = output(&mut from_guest, handle, id, tty) => Some(exit),
        () = input(channel, &mut to_guest, tty) => None,
    }
}

async fn output(
    from_guest: &mut ReadHalf<GuestChannel>,
    handle: &Handle,
    id: ChannelId,
    tty: bool,
) -> Exit {
    loop {
        let sent = match net::read_frame::<Event>(from_guest).await {
            Ok(Event::Data { stderr, bytes, .. }) if stderr => {
                handle.extended_data(id, STDERR, bytes).await.is_ok()
            }
            Ok(Event::Data { bytes, .. }) => handle.data(id, bytes).await.is_ok(),
            Ok(Event::Exit { outcome, .. }) => return exit(outcome),
            Ok(Event::Error { message }) => {
                return fail(handle, id, tty, &Error::internal(message)).await;
            }
            Ok(Event::Rejected { reason }) => {
                let error =
                    Error::internal(format!("the command's output was refused: {reason:?}"));
                return fail(handle, id, tty, &error).await;
            }
            Ok(Event::Gap { .. } | Event::Attached) => true,
            Err(error) => return fail(handle, id, tty, &Error::from(error)).await,
        };
        // The client is gone, so nobody reads a reason.
        if !sent {
            return Exit::Status(exit_code(Category::Internal).into());
        }
    }
}

// What the command gets for one message of the client, or `None` when the
// client left.
fn inputs(message: Option<ChannelMsg>, tty: bool) -> Option<Vec<Input>> {
    Some(match message {
        Some(ChannelMsg::Data { data }) => data
            .chunks(CHUNK)
            .map(|bytes| Input::Data {
                bytes: bytes.to_vec(),
            })
            .collect(),
        // A terminal has no end of input, and `sshd` ignores it there.
        Some(ChannelMsg::Eof) if tty => Vec::new(),
        Some(ChannelMsg::Eof) => vec![Input::Eof],
        Some(ChannelMsg::WindowChange {
            col_width,
            row_height,
            ..
        }) => size(col_width, row_height)
            .map(|size| Input::Resize { size })
            .into_iter()
            .collect(),
        Some(ChannelMsg::Signal { signal: named }) => signal(&named)
            .map(|signal| Input::Signal { signal })
            .into_iter()
            .collect(),
        None | Some(ChannelMsg::Close) => return None,
        Some(_) => Vec::new(),
    })
}

async fn input(channel: &mut Channel<Msg>, to_guest: &mut WriteHalf<GuestChannel>, tty: bool) {
    loop {
        let Some(inputs) = inputs(channel.wait().await, tty) else {
            let _ = net::write_frame(
                to_guest,
                &Input::Signal {
                    signal: Signal::HUP,
                },
            )
            .await;
            return;
        };
        for input in inputs {
            if net::write_frame(to_guest, &input).await.is_err() {
                // The output side reports how the command ended.
                future::pending::<()>().await;
            }
        }
    }
}

async fn finish(handle: &Handle, id: ChannelId, exit: Exit) {
    let _ = match exit {
        Exit::Status(status) => handle.exit_status_request(id, status).await,
        Exit::Signal(signal) => {
            let signal = named(signal).unwrap_or(Sig::TERM);
            handle
                .exit_signal_request(id, signal, false, String::new(), String::new())
                .await
        }
    };
    let _ = handle.eof(id).await;
    let _ = handle.close(id).await;
}
