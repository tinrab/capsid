use std::error::Error;

use super::{BootConfig, Network, Platform, Purpose};

type Result = std::result::Result<(), Box<dyn Error>>;

fn config() -> BootConfig {
    BootConfig {
        attempt: "0b6f3c1e-2a4d-4b8e-9f10-1234567890ab".into(),
        platform: Platform::Vm,
        purpose: Purpose::Application,
        fresh_template: false,
        network: Network::Egress,
        tcp_ports: vec![80, 8080],
    }
}

#[test]
fn test_a_kernel_argument_round_trips_among_other_arguments() -> Result {
    let argument = config().kernel_argument()?;
    assert!(!argument.contains(char::is_whitespace));
    let cmdline = format!("console=ttyS0 {argument} init=/init");
    assert_eq!(BootConfig::from_kernel_command_line(&cmdline)?, config());
    Ok(())
}

#[test]
fn test_malformed_or_hostile_configurations_are_refused() -> Result {
    assert!(BootConfig::from_kernel_command_line("console=ttyS0").is_err());
    assert!(BootConfig::from_kernel_command_line("cell.boot=a").is_err());
    assert!(BootConfig::from_kernel_command_line("cell.boot=!!").is_err());
    let oversized = format!("cell.boot={}", "a".repeat(8192));
    assert!(BootConfig::from_kernel_command_line(&oversized).is_err());
    let mut invalid = config();
    invalid.attempt = "../escape".into();
    assert!(BootConfig::decode(&serde_json::to_vec(&invalid)?).is_err());
    invalid = config();
    invalid.tcp_ports.push(0);
    assert!(BootConfig::decode(&serde_json::to_vec(&invalid)?).is_err());
    assert!(BootConfig::decode(br#"{"attempt":"a","unknown":true}"#).is_err());
    Ok(())
}
