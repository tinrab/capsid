use std::{
    collections::BTreeMap,
    mem,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_announce::{Announcement, Plan};
use capsid_core::{ErrorReport as _, diagnostic, sync::lock};
use capsid_edge::SharedAddresses;
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot};
use capsid_membership::load_membership;
use capsid_model::{
    NodeId, SharedAddressId,
    cluster::Role,
    edge::addresses::{AddressReport, AddressState, AddressStatus},
    time::UnixMillis,
};
use capsid_task::{Invocation, Task};
use futures_util::future::join_all;
use tokio::{
    io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::watch,
    time::{self, Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;

use crate::edge::{
    Share, Shares,
    addresses::{Credential, Order},
};

// The helper withdraws every address after a few seconds without a word.
const INTERVAL: Duration = Duration::from_secs(1);

// It runs a few commands, each with a limit of its own.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(15);

const RESTART_DELAY: Duration = Duration::from_secs(5);

// Keeps the shared addresses of this edge, through a helper that owns all that
// they need on the host.
pub(crate) struct Announcer {
    report: Arc<Mutex<AddressReport>>,
    task: ServiceTask<Error>,
}

impl Announcer {
    pub(crate) fn start(root: StateRoot, shares: &Shares, edge: SharedAddresses) -> Result<Self> {
        capsid_announce::check_tools()?;
        capsid_announce::check_capabilities()?;
        let report = Arc::default();
        let keeper = Keeper {
            root,
            shares: shares.current.subscribe(),
            edge,
            helper: Err(Absence {
                until: Instant::now(),
                reason: "the helper of shared addresses has yet to start".to_owned(),
            }),
            report: Arc::clone(&report),
        };
        let task = ServiceTask::spawn("shared addresses", |stop| keeper.run(stop));
        Ok(Self { report, task })
    }

    pub(crate) fn report(&self) -> AddressReport {
        lock(&self.report).clone()
    }

    pub(crate) fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    // Returns once the host has none of the addresses.
    pub(crate) async fn shutdown(self) -> Result<()> {
        self.task.shutdown().await
    }
}

struct Keeper {
    root: StateRoot,
    shares: watch::Receiver<Arc<Share>>,
    edge: SharedAddresses,
    helper: Result<UpkeepProcess, Absence>,
    report: Arc<Mutex<AddressReport>>,
}

// Why there is no helper, and when to start the next one.
struct Absence {
    until: Instant,
    reason: String,
}

impl Keeper {
    async fn run(mut self, stop: CancellationToken) -> Result<()> {
        let mut interval = time::interval(INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                _ = interval.tick() => {}
                // The shares outlive this task, so this only returns for a
                // change.
                _ = self.shares.changed() => {}
            }
            let share = Arc::clone(&self.shares.borrow_and_update());
            self.step(&share).await?;
        }

        if let Ok(helper) = self.helper {
            helper.stop().await?;
        }
        Ok(())
    }

    async fn step(&mut self, share: &Share) -> Result<()> {
        let orders = share
            .serving
            .as_ref()
            .map_or(&[][..], |serving| serving.addresses.as_slice());
        let problems = join_all(orders.iter().map(|order| problem(&self.edge, order))).await;
        let plan = plan(&self.root, self.edge.port(), orders, &problems)?;
        self.tell(&plan).await;
        let mut told = match &mut self.helper {
            Ok(helper) => mem::take(&mut helper.told),
            Err(absence) => plan
                .addresses
                .keys()
                .map(|id| {
                    let reason = Some(absence.reason.clone());
                    (*id, AddressStatus::new(AddressState::Failed, reason))
                })
                .collect(),
        };
        let mut report = AddressReport::new();
        for (order, problem) in orders.iter().zip(problems) {
            let mut status = status(order, problem, told.remove(&order.id));
            status.connections = self.edge.connections(order.spec.address);
            report.insert(order.id, status);
        }

        // The clients of an address go elsewhere once it leads elsewhere.
        self.edge.follow(
            &orders
                .iter()
                .filter(|order| order.refused.is_none())
                .map(|order| {
                    let left = report
                        .get(&order.id)
                        .is_some_and(|status| status.state == AddressState::Left);
                    (order.spec.address, left)
                })
                .collect(),
        );
        self.publish(report);
        Ok(())
    }

    fn publish(&self, mut report: AddressReport) {
        let mut held = lock(&self.report);
        for (id, status) in &mut report {
            status.since = held
                .get(id)
                .filter(|held| held.state == status.state)
                .map_or_else(|| Some(UnixMillis::now()), |held| held.since);
        }

        *held = report;
    }

    async fn tell(&mut self, plan: &Plan) {
        if self
            .helper
            .as_ref()
            .is_err_and(|absence| absence.until <= Instant::now())
        {
            self.helper = UpkeepProcess::start(&self.root).map_err(Absence::after);
        }

        if let Ok(helper) = &mut self.helper
            && let Err(error) = helper.tell(plan).await
        {
            helper.kill().await;
            self.helper = Err(Absence::after(error));
        }
    }
}

impl Absence {
    fn after(error: Error) -> Self {
        diagnostic::error!("shared addresses: {}", error.report());
        Self {
            until: Instant::now() + RESTART_DELAY,
            reason: error.to_string(),
        }
    }
}

// Why the edge can't serve clients at an address now. Nothing here asks the
// leader, so an edge keeps its addresses without one.
async fn problem(edge: &SharedAddresses, order: &Order) -> Option<String> {
    let problem = if let Some(refused) = &order.refused {
        refused.as_str()
    } else if order.credential == Credential::Sealed {
        "the keyring is sealed, so the edge has no password for the BGP sessions"
    } else if order.leave {
        "the node is being drained"
    } else if !edge.has_certificates() {
        "the edge has yet to get its certificates from the leader"
    } else if !edge.accepts(order.spec.address).await {
        "the edge takes no connections at the address"
    } else {
        return None;
    };
    Some(problem.to_owned())
}

fn plan(
    root: &StateRoot,
    port: u16,
    orders: &[Order],
    problems: &[Option<String>],
) -> Result<Plan> {
    let addresses: BTreeMap<SharedAddressId, Announcement> = orders
        .iter()
        .zip(problems)
        .filter(|(order, _)| order.refused.is_none())
        .map(|(order, problem)| {
            let password = match &order.credential {
                Credential::Password(password) => Some(password.clone()),
                Credential::None | Credential::Sealed => None,
            };
            let announcement = Announcement {
                spec: order.spec.clone(),
                password,
                serving: problem.is_none(),
                passes_to: order.passes_to,
                others: order.others.clone(),
            };
            (order.id, announcement)
        })
        .collect();
    let identity = if addresses.is_empty() {
        0
    } else {
        identity(load_membership(root, Role::Worker)?.certificate.member.node)
    };
    Ok(Plan {
        identity,
        port,
        addresses,
    })
}

// Most of a node ID is random.
fn identity(node: NodeId) -> u32 {
    let (time, middle, version, _) = node.as_uuid().as_fields();
    time ^ u32::from(middle) << 16 ^ u32::from(version)
}

fn status(order: &Order, problem: Option<String>, told: Option<AddressStatus>) -> AddressStatus {
    let Some(mut status) = told else {
        return AddressStatus::new(AddressState::Failed, problem);
    };
    if status.state == AddressState::Withdrawn {
        if order.leave {
            status.state = AddressState::Left;
        }

        status.reason = problem;
    }
    status
}

// `capsid internal edge-address`, which undoes all of its work when its input
// ends, for whatever reason this process died.
struct UpkeepProcess {
    child: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    told: AddressReport,
}

impl UpkeepProcess {
    fn start(root: &StateRoot) -> Result<Self> {
        let invocation = Invocation::new(root, Task::EdgeAddress);
        let mut child = Command::from(invocation.command(capsid_task::executable()?))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let (Some(input), Some(output)) = (child.stdin.take(), child.stdout.take()) else {
            return Err(Error::internal(
                "the helper of shared addresses has no pipes",
            ));
        };
        Ok(Self {
            child,
            input,
            output: BufReader::new(output).lines(),
            told: AddressReport::new(),
        })
    }

    async fn tell(&mut self, plan: &Plan) -> Result<()> {
        let mut line = serde_json::to_vec(plan)?;
        line.push(b'\n');
        let answered = time::timeout(ANSWER_TIMEOUT, async {
            self.input.write_all(&line).await?;
            self.output.next_line().await
        });
        let answer = answered.await.map_err(|elapsed| {
            Error::timed_out("the helper of shared addresses doesn't answer").with_source(elapsed)
        })?;
        match answer {
            Ok(Some(line)) => {
                self.told = serde_json::from_str(&line)?;
                Ok(())
            }
            Ok(None) => Err(Error::internal("the helper of shared addresses ended")),
            Err(error) => {
                Err(Error::internal("the helper of shared addresses ended").with_source(error))
            }
        }
    }

    async fn stop(self) -> Result<()> {
        let Self {
            mut child,
            input,
            output,
            ..
        } = self;
        drop((input, output));
        if time::timeout(ANSWER_TIMEOUT, child.wait()).await.is_err() {
            child.kill().await?;
            return Err(Error::timed_out(
                "the helper of shared addresses didn't give them up",
            ));
        }
        Ok(())
    }

    // Its daemons stop with it, and the next one undoes the rest.
    async fn kill(&mut self) {
        if let Err(error) = self.child.kill().await {
            diagnostic::error!("the helper of shared addresses: {}", error.report());
        }
    }
}
