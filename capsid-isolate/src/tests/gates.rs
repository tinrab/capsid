// The output gate's cases from workerd's `src/workerd/io/io-gate-test.c++`
// (Apache-2.0), on an object's gate as this runtime keeps it: commits are
// acknowledged one at a time and in order, so a wait opens once every commit
// made before it is acknowledged. The input gate's cases are requests that
// meet `ctx.exclusive`, in `durables.rs`.

use std::{env, sync::Arc, time::Duration};

use capsid_core::testing::Result;
use capsid_model::durable::Limits;
use capsid_protocol::{ContentDigest, DurableClassId};
use tokio::sync::{mpsc, oneshot};

use crate::{
    body::Body,
    executor::objects::{Object, Objects, Reset},
    invocation::{Address, Answer, HttpResponse, ObjectName},
    sockets::Outgoing,
    tests::durables::Memory,
};

fn name() -> ObjectName {
    ObjectName {
        class: "rooms".to_owned(),
        key: "room".to_owned(),
    }
}

fn objects() -> Objects {
    let (alarms, _) = mpsc::unbounded_channel();
    let mut objects = Objects::new(
        env::temp_dir().join("capsid-isolate-gate-tests"),
        Arc::new(Memory::default()),
        Arc::default(),
        alarms,
    );
    let address = Address {
        class: DurableClassId::new(),
        name: name(),
        export: "Room".to_owned(),
        shard: 0,
        generation: 1,
        storage_mib: 16,
        idle: Duration::from_secs(10),
        limits: Limits::default(),
    };
    objects
        .table
        .insert(name(), Object::new(address, ContentDigest::of(b"v1"), 1));
    objects
}

fn object(objects: &mut Objects) -> Result<&mut Object> {
    Ok(objects.table.get_mut(&name()).ok_or("no object")?)
}

type Wait = oneshot::Receiver<Result<(), Reset>>;

fn opened(wait: &mut Wait) -> Option<bool> {
    match wait.try_recv() {
        Ok(Ok(())) => Some(true),
        Ok(Err(_)) => Some(false),
        Err(_) => None,
    }
}

fn wait(objects: &mut Objects) -> Result<Wait> {
    Ok(objects.gate(&name()).ok_or("no object")?)
}

fn answer(status: u16) -> Answer {
    Answer::Response(HttpResponse {
        status,
        headers: Vec::new(),
        body: Body::default(),
    })
}

// "OutputGate basics": with nothing unacknowledged a wait opens at once;
// waits taken while a commit is out open when it is acknowledged, and those
// after a second commit only when that one is.
#[test]
fn test_waits_open_in_order_as_their_commits_are_acknowledged() -> Result {
    let mut objects = objects();
    let mut free = wait(&mut objects)?;
    object(&mut objects)?.settle_gates();
    assert_eq!(opened(&mut free), Some(true));

    object(&mut objects)?.committed = 1;
    let mut first = wait(&mut objects)?;
    let mut second = wait(&mut objects)?;
    object(&mut objects)?.settle_gates();
    object(&mut objects)?.committed = 2;
    let mut third = wait(&mut objects)?;
    object(&mut objects)?.settle_gates();
    assert_eq!(
        (opened(&mut first), opened(&mut second), opened(&mut third)),
        (None, None, None)
    );

    object(&mut objects)?.acknowledged = 1;
    object(&mut objects)?.settle_gates();
    assert_eq!(opened(&mut first), Some(true));
    assert_eq!(opened(&mut second), Some(true));
    assert_eq!(opened(&mut third), None);

    object(&mut objects)?.acknowledged = 2;
    object(&mut objects)?.settle_gates();
    assert_eq!(opened(&mut third), Some(true));
    assert!(object(&mut objects)?.quiet());
    Ok(())
}

// Held responses and socket messages leave in the order they were made, each
// once the commits before it are acknowledged.
#[test]
fn test_responses_and_socket_messages_leave_in_order_behind_their_commits() -> Result {
    let mut objects = objects();
    object(&mut objects)?.committed = 1;
    let (first_reply, mut first) = oneshot::channel();
    object(&mut objects)?.hold(first_reply, answer(201));
    objects.send(&name(), 7, Outgoing::Text("one".to_owned()));
    assert_eq!(object(&mut objects)?.settle_gates(), Vec::new());

    object(&mut objects)?.committed = 2;
    let (second_reply, mut second) = oneshot::channel();
    object(&mut objects)?.hold(second_reply, answer(202));
    objects.send(&name(), 7, Outgoing::Text("two".to_owned()));
    assert_eq!(object(&mut objects)?.settle_gates(), Vec::new());
    assert!(first.try_recv().is_err());

    object(&mut objects)?.acknowledged = 1;
    let released = object(&mut objects)?.settle_gates();
    assert_eq!(released, vec![(7, Outgoing::Text("one".to_owned()))]);
    assert!(matches!(first.try_recv(), Ok(Answer::Response(response)) if response.status == 201));
    assert!(second.try_recv().is_err());

    object(&mut objects)?.acknowledged = 2;
    let released = object(&mut objects)?.settle_gates();
    assert_eq!(released, vec![(7, Outgoing::Text("two".to_owned()))]);
    assert!(matches!(second.try_recv(), Ok(Answer::Response(response)) if response.status == 202));
    Ok(())
}

// "OutputGate exception": a commit that fails breaks the gate. What waited
// for commits acknowledged before it left already; everything still held
// fails, responses become the reset's answer, and socket messages never
// leave.
#[test]
fn test_a_failed_commit_fails_everything_its_gate_still_holds() -> Result {
    let mut objects = objects();
    object(&mut objects)?.committed = 1;
    let mut before = wait(&mut objects)?;
    object(&mut objects)?.settle_gates();
    object(&mut objects)?.committed = 2;
    let mut after = wait(&mut objects)?;
    let (reply, mut held) = oneshot::channel();
    object(&mut objects)?.hold(reply, answer(200));
    objects.send(&name(), 3, Outgoing::Text("lost".to_owned()));
    object(&mut objects)?.settle_gates();

    object(&mut objects)?.acknowledged = 1;
    object(&mut objects)?.settle_gates();
    assert_eq!(opened(&mut before), Some(true));

    // Commit 2 fails.
    object(&mut objects)?.fail_gates("its commit failed", || {
        Answer::Reset("its commit failed".to_owned())
    });
    assert_eq!(opened(&mut after), Some(false));
    assert!(matches!(held.try_recv(), Ok(Answer::Reset(reason)) if reason.contains("commit")));
    assert!(object(&mut objects)?.sent.is_empty());
    object(&mut objects)?.acknowledged = 2;
    assert_eq!(object(&mut objects)?.settle_gates(), Vec::new());
    Ok(())
}

// "OutputGate canceled": a wait whose holder went away is simply dropped.
#[test]
fn test_a_wait_whose_holder_left_is_dropped() -> Result {
    let mut objects = objects();
    object(&mut objects)?.committed = 1;
    let dropped = wait(&mut objects)?;
    drop(dropped);
    let mut kept = wait(&mut objects)?;
    object(&mut objects)?.settle_gates();
    object(&mut objects)?.acknowledged = 1;
    object(&mut objects)?.settle_gates();
    assert_eq!(opened(&mut kept), Some(true));
    assert!(object(&mut objects)?.gated.is_empty());
    Ok(())
}

// "InputGate basics" and "nested critical sections": `ctx.exclusive` holds
// the object's events until its outermost section ends, and a failed one
// resets the object, as a failed critical section breaks workerd's gate.
#[test]
fn test_exclusive_sections_nest_and_a_failed_one_resets_the_object() -> Result {
    let mut objects = objects();
    objects.exclusive(&name(), true, false);
    objects.exclusive(&name(), true, false);
    objects.exclusive(&name(), false, false);
    assert!(object(&mut objects)?.exclusive.is_some());
    objects.exclusive(&name(), false, false);
    assert!(object(&mut objects)?.exclusive.is_none());
    assert!(object(&mut objects)?.failure.is_none());

    objects.exclusive(&name(), true, false);
    objects.exclusive(&name(), false, true);
    assert!(object(&mut objects)?.exclusive.is_none());
    assert!(object(&mut objects)?.failure.is_some());
    Ok(())
}
