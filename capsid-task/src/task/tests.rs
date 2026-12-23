use capsid_core::{Category, testing::Result};

use super::*;

#[test]
fn test_every_task_round_trips_through_its_arguments() -> Result {
    let owner = ProcessIdentity {
        pid: 42,
        start_ticks: 7,
    };
    let attempt = AttemptId::new();
    let other = [
        Task::PrepareImage {
            id: PreparationId::new(),
        },
        Task::PrepareImageWorker {
            id: PreparationId::new(),
            owner: owner.clone(),
        },
        Task::FormatPrivateDisk {
            instance: InstanceId::new(),
            attempt,
            staging: DiskStagingId::new(),
            owner: owner.clone(),
        },
        Task::PrepareVolume {
            id: VolumeId::new(),
        },
        Task::PublishService {
            workload: WorkloadId::new(),
        },
        Task::Confine {
            root: PathBuf::from("/var/lib/capsid/attempts/a/vm"),
            devices: vec!["kvm".to_owned(), "net/tun".to_owned()],
            program: vec![
                OsString::from("/usr/bin/firecracker"),
                OsString::from("--no-api"),
            ],
        },
        Task::Join {
            owner: owner.clone(),
            program: vec![
                OsString::from("/usr/bin/capsid"),
                OsString::from("internal"),
            ],
        },
        Task::EdgeAddress,
    ];
    let attempts = AttemptTask::ALL
        .iter()
        .map(|&kind| Task::Attempt { kind, attempt });
    for task in other.into_iter().chain(attempts) {
        let invocation = Invocation::new(&StateRoot::new("/var/lib/capsid"), task);
        let args = invocation.args();
        assert_eq!(args[0], SUBCOMMAND);
        assert_eq!(Invocation::parse(args.into_iter().skip(1))?, invocation);
    }
    Ok(())
}

#[test]
fn test_unknown_and_missing_flags_are_rejected() {
    let parse = |args: &[&str]| {
        Invocation::parse(args.iter().map(OsString::from))
            .err()
            .map(|error| (error.category(), error.to_string()))
    };
    let invalid = |message: &str| Some((Category::InvalidInput, message.to_owned()));
    assert_eq!(
        parse(&["supervise", "--state-dir", "/state"]),
        invalid("internal command flag --attempt is missing")
    );
    assert_eq!(
        parse(&["supervise", "--state-dir", "/state", "--attempt", "x"]),
        invalid("internal command flag --attempt has an invalid value")
    );
    assert_eq!(
        parse(&["mystery", "--state-dir", "/state"]),
        invalid("unknown internal command \"mystery\"")
    );
    assert_eq!(
        parse(&[
            "supervise",
            "--state-dir",
            "/state",
            "--attempt",
            &AttemptId::new().to_string(),
            "--extra",
            "1",
        ]),
        invalid("unexpected internal command argument \"--extra\"")
    );
}
