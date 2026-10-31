//! Host-only proxy probe with a journal-backed in-process fixture authority.
//! This does not attest guest firewall enforcement or enrolled-node authentication.

use std::io::{self, BufRead as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use cell::domain::{EgressGrantId, InstanceSpec, NodeId, RequestId, ResourceLimits};
use cell::egress::access::{Definition, Destination, Limits, Operation, Permission, Policy};
use cell::egress::gateway::{self, Authority, Authorized};
use cell::egress::grants::{
    Action, Grant, Handle, Issue, OperationFilter, Reply, Reservation, Scope,
};
use cell::egress::{EgressPolicy, NetworkOptions};
use cell::store::ControllerStore;
use serde::Deserialize;
use tokio::io::AsyncBufReadExt as _;
use tokio_util::sync::CancellationToken;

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

fn run_network(path: &std::ffi::OsStr) -> io::Result<()> {
    let config: NetworkConfig = serde_json::from_slice(&std::fs::read(path)?)?;
    let attempt = config.context.handle.scope.attempt;
    let directory = config.root.join("attempts").join(attempt.to_string());
    std::fs::create_dir_all(&directory)?;
    let mut lease = cell::egress::NetworkLease::start(
        &directory,
        attempt,
        rustix::process::geteuid().as_raw(),
        cell::egress::NetworkPlan {
            options: config.network,
            public: false,
            private: None,
            restricted: Some(config.context),
            proxy_socket: None,
        },
    )?;
    serde_json::to_writer(
        io::stdout().lock(),
        &serde_json::json!({"event":"network_ready", "pid":std::process::id(), "attempt":attempt}),
    )?;
    println!();
    io::stdout().flush()?;
    for line in io::stdin().lock().lines() {
        match line?.as_str() {
            "check" => lease.check()?,
            "stop" => break,
            _ => return Err(io::Error::other("unknown network fixture command")),
        }
    }
    lease.close()?;
    println!("{{\"event\":\"network_stopped\"}}");
    io::stdout().flush()
}

fn main() -> io::Result<()> {
    let arguments = std::env::args_os().skip(1).collect::<Vec<_>>();
    match arguments.as_slice() {
        [command, flag, root, attempt_flag, attempt]
            if flag == "--state-dir" && attempt_flag == "--attempt" =>
        {
            let attempt = attempt
                .to_str()
                .ok_or_else(|| io::Error::other("invalid attempt"))?
                .parse()
                .map_err(io::Error::other)?;
            match command.to_str() {
                Some("network-dns") => cell::egress::run_dns(std::path::Path::new(root), attempt),
                Some("network-proxy") => {
                    cell::egress::run_proxy(std::path::Path::new(root), attempt)
                }
                _ => Err(io::Error::other("unknown helper")),
            }
        }
        [command, path] if command == "--network" => run_network(path),
        [path] => tokio::runtime::Builder::new_current_thread()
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
    database: PathBuf,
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

fn now() -> io::Result<i64> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(io::Error::other)?;
    i64::try_from(elapsed.as_millis()).map_err(io::Error::other)
}

impl Authority for Fixture {
    async fn request(&self, action: Action) -> io::Result<Authorized> {
        let sent_at = tokio::time::Instant::now();
        let stage = match &action {
            Action::Reserve { .. } => "reserve",
            Action::Dispatch { .. } => "dispatch",
            Action::Credit { .. } => "credit",
            Action::Close { .. } => "close",
            _ => "",
        };
        let mut store = self
            .store
            .lock()
            .map_err(|_| io::Error::other("fixture authority poisoned"))?;
        let now_millis = now()?;
        let response = store
            .egress_request(&self.handle, action, now_millis)
            .map_err(|error| cell::error::BoundaryError::from(error).into_io())?;
        let mut loss = self
            .loss
            .lock()
            .map_err(|_| io::Error::other("fixture reply loss poisoned"))?;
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

async fn probe(path: &std::ffi::OsStr) -> io::Result<()> {
    let config: Config = serde_json::from_slice(&std::fs::read(path)?)?;
    std::fs::create_dir_all(&config.root)?;
    let mut store =
        ControllerStore::open(&config.root.join("controller.db")).map_err(io::Error::other)?;
    let mut permissions = Vec::new();
    for (authority, operation) in [
        ("page.fixture.test:80", Operation::Http),
        ("page.fixture.test:443", Operation::Connect),
        ("rebind.fixture.test:80", Operation::Http),
        ("mixed.fixture.test:80", Operation::Http),
        ("node.fixture.test:80", Operation::Http),
    ] {
        permissions.push(Permission {
            destination: Destination::authority(authority, None)?,
            operation,
        });
    }
    let policy = store
        .put_egress(
            RequestId::new(),
            "fixture",
            None,
            Definition::Policy(Policy {
                permissions,
                brokers: Default::default(),
                limits: config.limits,
            }),
        )
        .map_err(io::Error::other)?;
    let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"host-proxy-fixture", "image":"fixture", "argv":["/fixture"], "env":{},
        "resources":ResourceLimits::default(), "egress":EgressPolicy::Restricted(policy.reference)
    }))?;
    let instance = store
        .create(RequestId::new(), spec)
        .map_err(io::Error::other)?
        .instance;
    let grant = store
        .issue_egress_grant(
            Issue {
                request_id: RequestId::new(),
                scope: Scope {
                    node: NodeId::new(),
                    cluster: None,
                    instance: instance.id,
                    attempt: instance.attempt,
                },
            },
            now()?,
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
        database: config.root.join("controller.db"),
        loss: Mutex::new(ReplyLoss::Idle),
    });
    let resolver = cell::egress::resolver::Resolver::create(
        &NetworkOptions {
            dns_upstream: config.dns_upstream,
            protected_addresses: config.protected.clone(),
        },
        &config.protected,
    )?;
    let stop = CancellationToken::new();
    let serving: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>> = if let Some(socket) =
        config.authority_socket
    {
        let listener = tokio::net::UnixListener::bind(socket)?;
        let app = axum::Router::new().route("/v1/egress/local", axum::routing::post(
            |axum::extract::State(authority): axum::extract::State<Arc<Fixture>>, axum::Json(request): axum::Json<cell::egress::grants::Request>| async move {
                if request.handle != authority.handle {
                    return Err(axum::http::StatusCode::FORBIDDEN);
                }
                authority.request(request.action).await.map(|value| axum::Json(value.response)).map_err(|_| axum::http::StatusCode::FORBIDDEN)
            }
        )).with_state(Arc::clone(&authority));
        let shutdown = stop.clone();
        Box::pin(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
        })
    } else {
        let listeners = gateway::Listeners {
            tcp: tokio::net::TcpListener::bind(config.listen).await?,
            unix: None,
            proxy: gateway::PROXY_ADDRESS.to_owned(),
        };
        Box::pin(gateway::serve(
            listeners,
            resolver,
            Arc::clone(&authority),
            stop.clone(),
        ))
    };
    print(&grant, "ready")?;
    tokio::pin!(serving);
    let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();
    loop {
        tokio::select! {
            result = &mut serving => return result,
            line = lines.next_line() => {
                match line?.as_deref() {
                    Some("inspect") => print(&authority.store.lock().map_err(|_| io::Error::other("fixture poisoned"))?.egress_grant(id).map_err(io::Error::other)?, "inspect")?,
                    Some("revoke") => print(&authority.store.lock().map_err(|_| io::Error::other("fixture poisoned"))?.revoke_egress_grant(RequestId::new(), id, now()?).map_err(io::Error::other)?, "revoked")?,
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
                        *store = ControllerStore::open(&authority.database).map_err(io::Error::other)?;
                        print(&store.egress_grant(id).map_err(io::Error::other)?, "reopened")?;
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
        &authority
            .store
            .lock()
            .map_err(|_| io::Error::other("fixture poisoned"))?
            .egress_grant(id)
            .map_err(io::Error::other)?,
        "stopped",
    )
}
