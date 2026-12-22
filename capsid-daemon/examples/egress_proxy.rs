use std::{
    env,
    ffi::OsStr,
    fs, future,
    io::{self, BufRead as _, Write as _},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    path::PathBuf,
    pin::Pin,
    process,
    sync::{Arc, Mutex},
};

use axum::{extract::State, http::StatusCode, routing};
use capsid_attempt::network::{self, NetworkOptions};
use capsid_core::sync::lock;
use capsid_daemon::internal;
use capsid_database::StoreError;
use capsid_egress::{
    access::{Definition, Destination, Limits, Operation, Permission, Policy},
    gateway::{self, Authority, Authorized},
    grants::{self, Action, Grant, Handle, Issue, OperationFilter, Reply, Reservation, Scope},
    resolver::Resolver,
};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{
    EgressGrantId, EgressPolicy, InstanceSpec, NodeId, RequestId, Resources, RuntimeMode, Valid,
    api::route, time::UnixMillis,
};
use capsid_network::{GuestLink, NetworkLease, NetworkPlan, Uplink};
use capsid_protocol::network::PROXY_ADDRESS;
use capsid_store::{ControllerStore, NewInstance};
use rustix::process::geteuid;
use serde::Deserialize;
use tokio::{
    io::{AsyncBufReadExt as _, BufReader, stdin},
    net::{TcpListener, UnixListener},
    runtime,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

const DNS_PORT: u16 = 53;

const FIXTURE_IMAGE: &str =
    "sha256:0000000000000000000000000000000000000000000000000000000000000000";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    root: PathBuf,

    listen: SocketAddr,

    dns_upstream: Ipv4Addr,

    protected: Vec<Ipv4Addr>,

    limits: Limits,

    #[serde(default)]
    authority_socket: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NetworkConfig {
    root: PathBuf,

    context: gateway::Context,

    network: NetworkOptions,
}

fn run_network(path: &OsStr) -> io::Result<()> {
    let config: NetworkConfig = serde_json::from_slice(&fs::read(path)?)?;
    let attempt = config.context.handle.scope.attempt;
    let root = StateRoot::new(config.root);
    fs::create_dir_all(root.attempt(attempt))?;
    let mode = capsid_host::runtime_mode().map_err(capsid_host::Error::into_io)?;
    // A confined lease makes this user root in the attempt's user namespace.
    let owner = match mode {
        RuntimeMode::Jailed => geteuid().as_raw(),
        RuntimeMode::Confined => 0,
    };
    let mut lease = NetworkLease::start(
        &root,
        attempt,
        NetworkPlan {
            mode,
            options: config.network,
            mib_per_second: 8,
            uplink: Uplink::Restricted {
                authority: config.context,
            },
            private: None,
            link: GuestLink::Tap { owner },
        },
    )
    .map_err(Error::into_io)?;
    serde_json::to_writer(
        io::stdout().lock(),
        &serde_json::json!({"event":"network_ready", "pid":process::id(), "attempt":attempt}),
    )?;
    println!();
    io::stdout().flush()?;
    for line in io::stdin().lock().lines() {
        match line?.as_str() {
            "check" => lease.check().map_err(Error::into_io)?,
            "stop" => break,
            _ => return Err(io::Error::other("unknown network fixture command")),
        }
    }

    lease.close().map_err(Error::into_io)?;
    println!("{{\"event\":\"network_stopped\"}}");
    io::stdout().flush()
}

fn main() -> io::Result<()> {
    let arguments = env::args_os().skip(1).collect::<Vec<_>>();
    match arguments.as_slice() {
        [subcommand, helper @ ..] if subcommand == capsid_task::SUBCOMMAND => {
            internal::run(helper.iter().cloned()).map_err(Error::into_io)
        }
        [command, path] if command == "--network" => run_network(path),
        [path] => runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(probe(path)),
        _ => Err(io::Error::other(
            "expected proxy configuration or network helper arguments",
        )),
    }
}

struct Fixture {
    store: Mutex<ControllerStore>,

    handle: Handle,

    loss: Mutex<ReplyLoss>,
}

enum ReplyLoss {
    Idle,
    Armed(&'static str),
    Lost {
        stage: &'static str,
        reservation: Reservation,
    },
}

impl Authority for Fixture {
    fn request(
        &self,
        action: Action,
    ) -> impl Future<Output = capsid_egress::Result<Authorized>> + Send {
        future::ready(self.account(action).map_err(Into::into))
    }
}

impl Fixture {
    fn account(&self, action: Action) -> io::Result<Authorized> {
        let sent_at = Instant::now();
        let stage = match &action {
            Action::Reserve { .. } => "reserve",
            Action::Dispatch { .. } => "dispatch",
            Action::Credit { .. } => "credit",
            Action::Close { .. } => "close",
            _ => "",
        };
        let mut store = lock(&self.store);
        let response = store
            .egress_request(&self.handle, action, UnixMillis::now())
            .map_err(StoreError::into_io)?;
        let mut loss = lock(&self.loss);
        if matches!(*loss, ReplyLoss::Armed(selected) if selected == stage) {
            let Reply::Reservation(reservation) = response.reply else {
                return Err(io::Error::other("selected action returned no reservation"));
            };
            *loss = ReplyLoss::Lost { stage, reservation };
            return Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "fixture lost committed accounting reply",
            ));
        }
        Ok(Authorized { sent_at, response })
    }
}

fn print(grant: &Grant, event: &str) -> io::Result<()> {
    serde_json::to_writer(
        io::stdout().lock(),
        &serde_json::json!({"event":event,"grant":grant}),
    )?;
    writeln!(io::stdout())?;
    io::stdout().flush()
}

async fn probe(path: &OsStr) -> io::Result<()> {
    let config: Config = serde_json::from_slice(&fs::read(path)?)?;
    let root = StateRoot::new(config.root);
    fs::create_dir_all(&root)?;
    let replica =
        capsid_authority::Authority::isolated(&root.controller_db()).map_err(io::Error::other)?;
    let mut store = ControllerStore::open(&replica).map_err(io::Error::other)?;
    let mut permissions = Vec::new();
    for (authority, operation) in [
        ("page.fixture.test:80", Operation::Http),
        ("page.fixture.test:443", Operation::Connect),
        ("rebind.fixture.test:80", Operation::Http),
        ("mixed.fixture.test:80", Operation::Http),
        ("node.fixture.test:80", Operation::Http),
    ] {
        permissions.push(Permission {
            destination: Destination::authority(authority, None)
                .map_err(capsid_egress::Error::into_io)?,
            operation,
        });
    }

    let policy = store
        .put_egress(
            RequestId::new(),
            "fixture",
            None,
            Valid::create(Definition::Policy(Policy {
                permissions,
                brokers: Default::default(),
                limits: config.limits,
            }))
            .map_err(io::Error::other)?,
            UnixMillis::now(),
        )
        .map_err(io::Error::other)?;
    let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"host-proxy-fixture", "image":FIXTURE_IMAGE, "argv":["/fixture"], "environment":{},
        "resources":Resources::default(), "egress":EgressPolicy::Restricted(policy.reference)
    }))?;
    let node = NodeId::new();
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec, UnixMillis::now()).on(node))
        .map_err(io::Error::other)?
        .instance;
    let grant = store
        .issue_egress_grant(
            Issue {
                request_id: RequestId::new(),
                scope: Scope {
                    node,
                    cluster: None,
                    instance: instance.id,
                    attempt: instance.attempt,
                },
            },
            UnixMillis::now(),
        )
        .map_err(io::Error::other)?;
    let id: EgressGrantId = grant.id;
    let handle = Handle {
        grant: id,
        scope: grant.scope.clone(),
    };
    let authority = Arc::new(Fixture {
        store: Mutex::new(store),
        handle,
        loss: Mutex::new(ReplyLoss::Idle),
    });
    let resolver = Resolver::create(
        SocketAddrV4::new(config.dns_upstream, DNS_PORT),
        network::blocked_networks().map_err(Error::into_io)?,
        config.protected.iter().copied().collect(),
    )
    .map_err(capsid_egress::Error::into_io)?;
    let stop = CancellationToken::new();
    let serving: Pin<Box<dyn Future<Output = io::Result<()>>>> =
        if let Some(socket) = config.authority_socket {
            let listener = UnixListener::bind(socket)?;
            let app = axum::Router::new()
                .route(
                    route::EGRESS_LOCAL,
                    routing::post(
                        |State(authority): State<Arc<Fixture>>,
                         axum::Json(request): axum::Json<grants::Request>| async move {
                            if request.handle != authority.handle {
                                return Err(StatusCode::FORBIDDEN);
                            }
                            // no-slop-allow: no-discarded-error -- the fixture answers every refusal alike
                            authority
                                .request(request.action)
                                .await
                                .map(|value| axum::Json(value.response))
                                .map_err(|_| StatusCode::FORBIDDEN)
                        },
                    ),
                )
                .with_state(Arc::clone(&authority));
            let shutdown = stop.clone();
            Box::pin(async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(shutdown.cancelled_owned())
                    .await
            })
        } else {
            let listener = gateway::Listener {
                tcp: TcpListener::bind(config.listen).await?,
                proxy: PROXY_ADDRESS.to_owned(),
            };
            let authority = Arc::clone(&authority);
            let stop = stop.clone();
            Box::pin(async move {
                gateway::serve(listener, resolver, authority, stop)
                    .await
                    .map_err(capsid_egress::Error::into_io)
            })
        };
    print(&grant, "ready")?;
    tokio::pin!(serving);
    let mut lines = BufReader::new(stdin()).lines();
    loop {
        tokio::select! {
            result = &mut serving => return result,
            line = lines.next_line() => {
                match line?.as_deref() {
                    Some("inspect") => print(&authority.store.lock().map_err(|_| io::Error::other("fixture poisoned"))?.find_egress_grant(id).map_err(io::Error::other)?, "inspect")?,
                    Some("revoke") => print(&authority.store.lock().map_err(|_| io::Error::other("fixture poisoned"))?.revoke_egress_grant(RequestId::new(), id, UnixMillis::now()).map_err(io::Error::other)?, "revoked")?,
                    Some(command @ ("lose-reserve" | "lose-dispatch" | "lose-credit" | "lose-close")) => {
                        let stage = match command {
                            "lose-reserve" => "reserve",
                            "lose-dispatch" => "dispatch",
                            "lose-credit" => "credit",
                            _ => "close",
                        };
                        *authority.loss.lock().map_err(|_| io::Error::other("fixture reply loss poisoned"))? = ReplyLoss::Armed(stage);
                        println!("{{\"event\":\"armed\",\"stage\":\"{stage}\"}}");
                        io::stdout().flush()?;
                    }
                    Some("loss") => {
                        let loss = authority.loss.lock().map_err(|_| io::Error::other("fixture reply loss poisoned"))?;
                        let ReplyLoss::Lost { stage, reservation } = &*loss else {
                            return Err(io::Error::other("selected reply has not been lost"));
                        };
                        serde_json::to_writer(io::stdout().lock(), &serde_json::json!({"event":"lost","stage":stage,"reservation":reservation}))?;
                        println!();
                        io::stdout().flush()?;
                    }
                    Some("reopen") => {
                        let mut store = authority.store.lock().map_err(|_| io::Error::other("fixture poisoned"))?;
                        *store = ControllerStore::open(&store.authority()).map_err(io::Error::other)?;
                        print(&store.find_egress_grant(id).map_err(io::Error::other)?, "reopened")?;
                    }
                    Some("operations") => {
                        let page = authority.store.lock().map_err(|_| io::Error::other("fixture poisoned"))?.egress_operations(id, OperationFilter::All, None).map_err(io::Error::other)?;
                        serde_json::to_writer(io::stdout().lock(), &page)?;
                        println!();
                        io::stdout().flush()?;
                    }
                    Some("stop") | None => break,
                    _ => return Err(io::Error::other("unknown fixture control command")),
                }
            }
        }
    }

    stop.cancel();
    serving.await?;
    print(
        &lock(&authority.store)
            .find_egress_grant(id)
            .map_err(io::Error::other)?,
        "stopped",
    )
}
