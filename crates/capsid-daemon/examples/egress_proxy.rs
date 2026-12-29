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
    access::{Definition, Destination, Limits, Operation, Permission, Permissions, Policy},
    gateway::{self, Authority, Authorized},
    grants::{self, Action, Grant, Handle, Issue, OperationFilter, Reply, Reservation, Scope},
    resolver::Resolver,
};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{
    EgressPolicy, InstanceSpec, NodeId, RequestId, Resources, RuntimeMode, Valid, api::route,
    time::UnixMillis,
};
use capsid_network::{GuestLink, NetworkLease, NetworkPlan, Uplink};
use capsid_protocol::network::PROXY_ADDRESS;
use capsid_store::{ControllerStore, NewInstance};
use rustix::process::geteuid;
use serde::{Deserialize, Serialize};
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
    print(&serde_json::json!({"event":"network_ready", "pid":process::id(), "attempt":attempt}))?;
    for line in io::stdin().lock().lines() {
        match line?.as_str() {
            "check" => lease.check().map_err(Error::into_io)?,
            "stop" => break,
            _ => return Err(io::Error::other("unknown network fixture command")),
        }
    }

    lease.close().map_err(Error::into_io)?;
    print(&serde_json::json!({"event":"network_stopped"}))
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

    fn lose(&self, stage: &'static str) -> io::Result<()> {
        *lock(&self.loss) = ReplyLoss::Armed(stage);
        print(&serde_json::json!({"event":"armed","stage":stage}))
    }

    fn answer(&self, command: &str) -> io::Result<()> {
        let id = self.handle.grant;
        let mut store = lock(&self.store);
        match command {
            "inspect" => print_grant(
                "inspect",
                &store.find_egress_grant(id).map_err(io::Error::other)?,
            ),
            "revoke" => print_grant(
                "revoked",
                &store
                    .revoke_egress_grant(RequestId::new(), id, UnixMillis::now())
                    .map_err(io::Error::other)?,
            ),
            "reopen" => {
                *store = ControllerStore::open(&store.authority()).map_err(io::Error::other)?;
                print_grant(
                    "reopened",
                    &store.find_egress_grant(id).map_err(io::Error::other)?,
                )
            }
            "operations" => print(
                &store
                    .list_egress_operations(id, OperationFilter::All, None)
                    .map_err(io::Error::other)?,
            ),
            "lose-reserve" => self.lose("reserve"),
            "lose-dispatch" => self.lose("dispatch"),
            "lose-credit" => self.lose("credit"),
            "lose-close" => self.lose("close"),
            "loss" => {
                let loss = lock(&self.loss);
                let ReplyLoss::Lost { stage, reservation } = &*loss else {
                    return Err(io::Error::other("selected reply has not been lost"));
                };
                print(&serde_json::json!({"event":"lost","stage":stage,"reservation":reservation}))
            }
            _ => Err(io::Error::other("unknown fixture control command")),
        }
    }
}

fn print(value: &impl Serialize) -> io::Result<()> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, value)?;
    writeln!(out)?;
    out.flush()
}

fn print_grant(event: &str, grant: &Grant) -> io::Result<()> {
    print(&serde_json::json!({"event":event,"grant":grant}))
}

// A store with one instance, whose restricted egress has the grant.
fn grant_egress(root: PathBuf, limits: Limits) -> io::Result<(ControllerStore, Grant)> {
    let root = StateRoot::new(root);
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
                .map_err(capsid_egress::Error::into_io)?
                .into(),
            operation,
        });
    }

    let policy = store
        .put_egress(
            RequestId::new(),
            "fixture",
            None,
            Valid::create(Definition::Policy(Policy {
                permissions: Permissions::Only(permissions),
                via: None,
                brokers: Default::default(),
                limits,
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
    Ok((store, grant))
}

// Answers the grant's requests on a socket, for a gateway in another process.
fn account(authority: Arc<Fixture>) -> axum::Router {
    let answer = |State(authority): State<Arc<Fixture>>,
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
    };
    axum::Router::new()
        .route(route::EGRESS_LOCAL, routing::post(answer))
        .with_state(authority)
}

async fn probe(path: &OsStr) -> io::Result<()> {
    let config: Config = serde_json::from_slice(&fs::read(path)?)?;
    let (store, grant) = grant_egress(config.root, config.limits)?;
    let authority = Arc::new(Fixture {
        store: Mutex::new(store),
        handle: Handle {
            grant: grant.id,
            scope: grant.scope.clone(),
        },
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
            let app = account(Arc::clone(&authority));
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
    print_grant("ready", &grant)?;
    tokio::pin!(serving);
    let mut lines = BufReader::new(stdin()).lines();
    loop {
        tokio::select! {
            result = &mut serving => return result,
            line = lines.next_line() => {
                match line?.as_deref() {
                    Some("stop") | None => break,
                    Some(command) => authority.answer(command)?,
                }
            }
        }
    }

    stop.cancel();
    serving.await?;
    print_grant(
        "stopped",
        &lock(&authority.store)
            .find_egress_grant(grant.id)
            .map_err(io::Error::other)?,
    )
}
