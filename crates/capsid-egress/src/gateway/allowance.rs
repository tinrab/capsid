use std::{
    future,
    sync::Mutex,
    task::{Context, Poll, Waker},
    time::Duration,
};

use capsid_core::{sync::lock, units::MIB};
use tokio::{sync::Notify, time};

use crate::{
    access::Limits,
    error::{Error, Result},
    gateway::Authority,
    lease::{Answer, Ask, Portion},
};

// What the helper asks the leader for at a time.
const PORTION: Portion = Portion {
    requests: 32,
    bytes: 4 * MIB,
};

const RETRY_DELAY: Duration = Duration::from_secs(1);

// The part of a policy's limits that the leader handed to this helper, spent
// here without asking for each request.
#[derive(Default)]
pub(crate) struct Allowance {
    state: Mutex<State>,

    wanted: Notify,
}

#[derive(Default)]
struct State {
    requests: Purse,

    bytes: Purse,

    waiting: Vec<Waker>,
}

#[derive(Default)]
struct Purse {
    limit: Option<u64>,

    held: u64,

    // The leader has nothing left to hand out.
    is_last: bool,
}

impl Purse {
    fn follow(&mut self, limit: Option<u64>) {
        if self.limit != limit {
            self.limit = limit;
            self.is_last = false;
        }
    }

    // As much of `wanted` as there is, or `Pending` until more comes.
    fn take(&mut self, wanted: u64) -> Poll<Result<u64>> {
        if self.limit.is_none() {
            return Poll::Ready(Ok(wanted));
        }

        if self.held == 0 {
            return if self.is_last {
                Poll::Ready(Err(Error::quota_exceeded(
                    "the limit of the egress policy is reached",
                )))
            } else {
                Poll::Pending
            };
        }

        let taken = wanted.min(self.held);
        self.held -= taken;
        Poll::Ready(Ok(taken))
    }

    fn put_back(&mut self, amount: u64) {
        if self.limit.is_some() {
            self.held += amount;
        }
    }

    fn wanted(&self, portion: u64) -> u64 {
        if self.limit.is_some() && !self.is_last && self.held < portion / 2 {
            portion
        } else {
            0
        }
    }

    fn add(&mut self, asked: u64, given: u64) {
        self.held += given;
        if asked > 0 && given == 0 {
            self.is_last = true;
        }
    }

    fn rest(&self) -> u64 {
        if self.limit.is_some() { self.held } else { 0 }
    }
}

impl State {
    fn wanted(&self) -> Portion {
        Portion {
            requests: self.requests.wanted(PORTION.requests),
            bytes: self.bytes.wanted(PORTION.bytes),
        }
    }

    fn wake(&mut self) {
        for waker in self.waiting.drain(..) {
            waker.wake();
        }
    }
}

impl Allowance {
    pub(crate) fn follow(&self, limits: &Limits) {
        let mut state = lock(&self.state);
        state.requests.follow(limits.requests);
        state.bytes.follow(limits.bytes);
        state.wake();
        self.wanted.notify_one();
    }

    fn poll(
        &self,
        cx: &Context<'_>,
        take: impl FnOnce(&mut State) -> Poll<Result<u64>>,
    ) -> Poll<Result<u64>> {
        let mut state = lock(&self.state);
        let taken = take(&mut state);
        if taken.is_pending() {
            state.waiting.push(cx.waker().clone());
        }

        if state.wanted() != Portion::default() {
            self.wanted.notify_one();
        }
        taken
    }

    pub(crate) async fn request(&self) -> Result<()> {
        future::poll_fn(|cx| self.poll(cx, |state| state.requests.take(1))).await?;
        Ok(())
    }

    // The bytes, at most `wanted`, that may move now.
    pub(crate) fn poll_bytes(&self, cx: &Context<'_>, wanted: u64) -> Poll<Result<u64>> {
        self.poll(cx, |state| state.bytes.take(wanted))
    }

    pub(crate) fn put_back(&self, bytes: u64) {
        if bytes > 0 {
            lock(&self.state).bytes.put_back(bytes);
        }
    }

    // Asks the leader for more before a purse is empty.
    pub(crate) async fn supply<A: Authority>(&self, authority: &A) {
        loop {
            self.wanted.notified().await;
            loop {
                let asked = lock(&self.state).wanted();
                if asked == Portion::default() {
                    break;
                }

                if let Ok(Answer::Taken(given)) = authority.ask(Ask::Take(asked)).await {
                    let mut state = lock(&self.state);
                    state.requests.add(asked.requests, given.requests);
                    state.bytes.add(asked.bytes, given.bytes);
                    state.wake();
                    break;
                }

                time::sleep(RETRY_DELAY).await;
            }
        }
    }

    // What wasn't spent.
    pub(crate) fn rest(&self) -> Option<Portion> {
        let state = lock(&self.state);
        let rest = Portion {
            requests: state.requests.rest(),
            bytes: state.bytes.rest(),
        };
        (rest != Portion::default()).then_some(rest)
    }
}
