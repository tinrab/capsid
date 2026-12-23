use std::{
    io::Read,
    net::{Ipv4Addr, TcpListener, TcpStream},
    time::Instant,
};

use capsid_model::{PublishedPort, private_network::Sleeper};

use super::*;

const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);

fn free_port() -> Result<PublishedPort> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    Ok(format!("127.0.0.1:{port}:80").parse()?)
}

fn connect(port: &PublishedPort) -> Result<TcpStream> {
    let stream = TcpStream::connect((port.bind_address, port.host_port.get()))?;
    stream.set_read_timeout(Some(ANSWER_TIMEOUT))?;
    Ok(stream)
}

fn poll(worker: &mut Worker) -> Result {
    let instances = worker.journal.list_execution_instances()?;
    worker
        .sleeping_ports
        .poll(&worker.root, &worker.journal, &instances);
    Ok(())
}

// An instance with a published port whose attempt has ended.
fn stopped() -> Result<(
    tempfile::TempDir,
    Worker,
    Controller,
    Instance,
    PublishedPort,
)> {
    let (temporary, mut worker, mut controller, other, _) = uncreated_attempt(EgressPolicy::None)?;
    let port = free_port()?;
    let spec = InstanceSpec {
        name: valid_name("web"),
        published_ports: vec![port.clone()],
        ..other.spec
    };
    let instance = controller.create(&mut worker, spec)?;
    controller.request(&mut worker, instance.id, OperationKind::Stop)?;
    worker.sleepers().replace([Sleeper {
        instance: instance.id,
        arrived: Vec::new(),
    }]);
    poll(&mut worker)?;
    assert!(
        connect(&port).is_err(),
        "the supervisor may still need the port"
    );

    let outcome = ObservedState::Stopped { outcome: None };
    worker.journal.put_attempt(
        &WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: worker.boot,
            supervisor: None,
            observed: outcome.clone(),
            cleanup: CleanupState::TerminationConfirmed,
        },
        UnixMillis::now(),
    )?;
    worker
        .journal
        .observe_execution(instance.id, instance.attempt, outcome)?;
    controller.deliver(&mut worker)?;
    poll(&mut worker)?;
    Ok((temporary, worker, controller, instance, port))
}

fn held(worker: &mut Worker, id: InstanceId) -> Result {
    let deadline = Instant::now() + ANSWER_TIMEOUT;
    while worker.sleepers().waiting().get(&id) != Some(&1) {
        if Instant::now() > deadline {
            return Err("the connection is not held".into());
        }
        poll(worker)?;
    }
    Ok(())
}

fn closed(mut stream: TcpStream) -> Result {
    assert_eq!(stream.read(&mut [0])?, 0);
    Ok(())
}

#[test]
fn test_a_wake_frees_the_ports_and_keeps_the_connections() -> Result {
    let (_temporary, mut worker, mut controller, instance, port) = stopped()?;
    let caller = connect(&port)?;
    held(&mut worker, instance.id)?;
    controller.request(&mut worker, instance.id, OperationKind::Start)?;
    // The leader drops it from the list once the restore has settled.
    worker.sleepers().replace([]);
    poll(&mut worker)?;

    let supervisor = TcpListener::bind((port.bind_address, port.host_port.get()))?;
    poll(&mut worker)?;
    held(&mut worker, instance.id)?;

    // It goes away before it is ready.
    drop(supervisor);
    controller.request(&mut worker, instance.id, OperationKind::Stop)?;
    poll(&mut worker)?;
    closed(caller)?;
    assert!(worker.sleepers().waiting().is_empty());
    Ok(())
}

#[test]
fn test_a_sandbox_stopped_for_good_gives_up_its_ports() -> Result {
    let (_temporary, mut worker, _controller, instance, port) = stopped()?;
    let caller = connect(&port)?;
    held(&mut worker, instance.id)?;
    worker.sleepers().replace([]);
    poll(&mut worker)?;
    closed(caller)?;
    assert!(connect(&port).is_err());
    Ok(())
}

#[test]
fn test_a_sandbox_that_fell_asleep_elsewhere_has_its_ports_here() -> Result {
    let (_temporary, mut worker, _controller, _, _) = uncreated_attempt(EgressPolicy::None)?;
    let port = free_port()?;
    let id = InstanceId::new();
    worker.sleepers().replace([Sleeper {
        instance: id,
        arrived: vec![port.clone()],
    }]);
    poll(&mut worker)?;
    let caller = connect(&port)?;
    held(&mut worker, id)?;

    // It woke on yet another worker.
    worker.sleepers().replace([]);
    poll(&mut worker)?;
    closed(caller)?;
    assert!(connect(&port).is_err());
    Ok(())
}
