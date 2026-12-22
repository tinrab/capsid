use std::{pin::Pin, time::Duration};

use capsid_error::Result;
use capsid_host::with_deadline;
use capsid_model::NodeId;
use tokio::{
    sync::mpsc,
    time::{self, Instant},
};

// How long one request to a replica may take.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

// How long a claim that has its majorities still waits for the other
// replicas' answers, which may hold something newer, before a lost worker's
// timeout.
pub const CLAIM_GRACE: Duration = Duration::from_millis(250);

pub type Sending<'a, Reply> = Pin<Box<dyn Future<Output = Result<Reply>> + Send + 'a>>;

// The way to the other workers that keep replicas.
pub trait Peers<Request, Reply>: Send + Sync {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply>;
}

pub async fn send<Request, Reply>(
    peers: &dyn Peers<Request, Reply>,
    node: NodeId,
    request: Request,
    timeout: Duration,
) -> Result<Reply> {
    with_deadline(
        timeout,
        &format!("a request to the replica on worker {node}"),
        peers.send(node, request),
    )
    .await?
}

// Asks every node, each in a task of its own that ends whatever becomes of
// the caller, and gives `take` each answer until all are in or `grace` has
// passed since `take` first said that it has enough.
pub async fn ask<T, F>(
    nodes: impl IntoIterator<Item = NodeId>,
    send: impl Fn(NodeId) -> F,
    mut take: impl FnMut(NodeId, Result<T>) -> bool,
    grace: Duration,
) where
    T: Send + 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    let (sent, mut answers) = mpsc::unbounded_channel();
    for node in nodes {
        let answer = send(node);
        let sent = sent.clone();
        tokio::spawn(async move {
            let _ = sent.send((node, answer.await));
        });
    }

    drop(sent);
    let mut deadline = None;
    loop {
        let answer = match deadline {
            Some(deadline) => time::timeout_at(deadline, answers.recv())
                .await
                .unwrap_or_default(),
            None => answers.recv().await,
        };
        let Some((node, answer)) = answer else {
            return;
        };
        if take(node, answer) && deadline.is_none() {
            deadline = Some(Instant::now() + grace);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn test_a_slow_node_holds_the_answer_only_for_the_grace() {
        let nodes: Vec<NodeId> = (0..3).map(|_| NodeId::new()).collect();
        let slow = nodes[2];
        let answer = |node: NodeId| async move {
            if node == slow {
                time::sleep(REQUEST_TIMEOUT).await;
            }
            Ok(())
        };
        let started = Instant::now();
        let mut taken = 0;
        let enough = |_, _| {
            taken += 1;
            taken >= 2
        };
        ask(nodes.clone(), answer, enough, CLAIM_GRACE).await;
        assert_eq!(taken, 2);
        assert!(started.elapsed() >= CLAIM_GRACE && started.elapsed() < REQUEST_TIMEOUT);

        let started = Instant::now();
        let mut taken = 0;
        let all = |_, _| {
            taken += 1;
            false
        };
        ask(nodes, answer, all, CLAIM_GRACE).await;
        assert_eq!(taken, 3);
        assert!(started.elapsed() >= REQUEST_TIMEOUT);
    }
}
