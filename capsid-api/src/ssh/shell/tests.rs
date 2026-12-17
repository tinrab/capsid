use super::*;

#[test]
fn test_a_shell_runs_the_login_shell_and_a_command_runs_through_sh() {
    assert_eq!(argv(Command::Shell), ["sh", "-c", LOGIN_SHELL]);
    assert_eq!(
        argv(Command::Exec("echo $HOME; exit 3".to_owned())),
        ["sh", "-c", "echo $HOME; exit 3"]
    );
}

#[test]
fn test_only_the_default_accepted_variables_pass() {
    for name in ["TERM", "LANG", "LC_ALL", "LC_CTYPE"] {
        assert!(accepts(name), "{name}");
    }
    for name in ["PATH", "LD_PRELOAD", "HOME", "LANGUAGE"] {
        assert!(!accepts(name), "{name}");
    }
}

#[test]
fn test_sizes_and_signals_map_to_what_the_agent_takes() {
    assert_eq!(
        size(120, 40),
        Some(Size {
            rows: 40,
            columns: 120
        })
    );
    assert_eq!(size(0, 40), None);
    assert_eq!(size(70_000, 40), None);
    assert_eq!(signal_number(&Sig::INT), Some(2));
    assert_eq!(signal_number(&Sig::TERM), Some(15));
    assert_eq!(signal_number(&Sig::KILL), None);
    assert_eq!(signal_number(&Sig::USR1), None);
}

#[test]
fn test_exits_map_to_a_status_or_a_named_signal() {
    assert_eq!(exit(ExitOutcome::Code(0)), Exit::Status(0));
    assert_eq!(exit(ExitOutcome::Code(7)), Exit::Status(7));
    assert_eq!(exit(ExitOutcome::Code(256 + 3)), Exit::Status(3));
    assert_eq!(exit(ExitOutcome::Signal(9)), Exit::Signal(9));
    assert!(matches!(named(9), Some(Sig::KILL)));
    assert!(matches!(named(15), Some(Sig::TERM)));
    assert_eq!(exit(ExitOutcome::Signal(31)), Exit::Status(159));
    assert_eq!(exit(ExitOutcome::Unhealthy), Exit::Signal(15));
}

#[test]
fn test_client_messages_become_inputs_the_agent_accepts() {
    let data = |length| ChannelMsg::Data {
        data: vec![b'x'; length].into(),
    };
    let sizes = |inputs: Option<Vec<Input>>| -> Option<Vec<usize>> {
        inputs.map(|inputs| {
            inputs
                .iter()
                .map(|input| match input {
                    Input::Data { bytes } => bytes.len(),
                    _ => 0,
                })
                .collect()
        })
    };
    assert_eq!(
        sizes(inputs(Some(data(CHUNK * 2 + 1)), false)),
        Some(vec![CHUNK, CHUNK, 1])
    );
    assert!(matches!(
        inputs(Some(ChannelMsg::Eof), false).as_deref(),
        Some([Input::Eof])
    ));
    assert!(matches!(
        inputs(Some(ChannelMsg::Eof), true).as_deref(),
        Some([])
    ));
    let resize = ChannelMsg::WindowChange {
        col_width: 80,
        row_height: 24,
        pix_width: 0,
        pix_height: 0,
    };
    assert!(matches!(
        inputs(Some(resize), true).as_deref(),
        Some([Input::Resize {
            size: Size {
                rows: 24,
                columns: 80
            }
        }])
    ));
    let kill = ChannelMsg::Signal { signal: Sig::KILL };
    assert!(matches!(inputs(Some(kill), false).as_deref(), Some([])));
    assert!(inputs(Some(ChannelMsg::Close), false).is_none());
    assert!(inputs(None, false).is_none());
}
