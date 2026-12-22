use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    net::IpAddr,
    num::NonZeroU16,
    sync::{
        Mutex,
        atomic::{AtomicU32, Ordering},
    },
};

use capsid_client::Attachment;
use capsid_core::{len_u64, sync::lock, testing::Result};
use capsid_host::net::{Framed, hop};
use capsid_identity::{
    certificates,
    testing::{self, key_pem},
    workload::{generate_token_key, jwk, sign_pass, sign_token},
};
use capsid_model::{
    ApiKeyId, AttemptId, CallId, DurableClassId, FunctionId, InstanceId, NodeId, OidcId, PassId,
    ProjectId, RouteId, SessionId, WorkloadId,
    access::Principal,
    certificate::IssuedCertificate,
    durable::{ObjectCall, shard_of},
    edge::{
        Access, Destination, KEY_PREFIX, KeyGrant, KeySource, Limits, ShardRoute, Table, TableKey,
        TableRoute, Used,
        calls::{Reply, RouteCall, Step},
        passes::{Entered, PassClaims},
    },
    function::{Answer, Format, Outcome, Payload, StreamPage},
    identity::{AttemptClaims, Claims, Jwks},
    private_network::{Canary, Endpoint},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use http_body_util::{BodyExt as _, Full};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    upgrade,
};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use tokio::{
    io::{self, AsyncReadExt as _},
    net::TcpStream,
    sync::{Notify, watch},
    time::Instant,
};
use tokio_rustls::TlsConnector;

use super::*;
use crate::{
    Calling, Challenging, Connected, Connecting, Entering, Managed, Opening, Syncing, Waiting,
    attempts::RETRY_INTERVAL, refusal::Refusal,
};

const SECRET: &str = "csk_test";

// Each replica answers with its number and the request as it saw it. One for
// `/hold` answers only once `released` is notified.
struct Fake {
    table: watch::Sender<Arc<Table>>,

    replicas: Mutex<HashMap<AttemptId, u32>>,

    connects: AtomicU32,

    released: Arc<Notify>,

    held: Arc<AtomicU32>,

    waiting: Arc<AtomicU32>,

    // Replicas whose slots other edges have taken.
    full: Mutex<Vec<AttemptId>>,

    // Workers in another region.
    far: Mutex<BTreeSet<NodeId>>,

    steps: Mutex<Vec<RouteCall>>,

    used: Mutex<HashMap<RouteId, Used>>,

    answers: Mutex<BTreeMap<(RouteId, u16), u64>>,

    // The requests to durables, with the owners they went to, and the
    // generations whose owners answer that the shard moved.
    durables: Mutex<Vec<(Endpoint, ObjectCall)>>,

    moved: Mutex<Vec<u64>>,

    // The leader's challenges, and the ACME certificates the edge holds.
    challenges: Mutex<HashMap<String, Vec<u8>>>,

    // What tickets are good for, by host and ticket, once.
    tickets: Mutex<HashMap<(String, String), Entered>>,

    managed: watch::Sender<Arc<Managed>>,

    // The hosts, clients, and origins of the requests to the API.
    apis: Mutex<Vec<(String, IpAddr, String)>>,
}

impl Fake {
    // A function that says its input, in two pieces if it is a stream. One
    // whose input has `hang` never ends, and one with `raise` fails.
    fn step(&self, call: RouteCall) -> Reply {
        let mut steps = lock(&self.steps);
        steps.push(call.clone());
        let sent = |id: CallId| {
            steps.iter().find_map(|old| match &old.step {
                Step::Submit(new) if new.id == id && old.caller == call.caller => {
                    Some(String::from_utf8_lossy(&new.input.data).into_owned())
                }
                _ => None,
            })
        };
        let answer = |id: CallId| {
            let outcome = sent(id).map(|input| {
                let value = Payload {
                    format: Format::Json,
                    data: input.clone().into_bytes(),
                    parts: Vec::new(),
                };
                if input.contains("raise") {
                    Outcome::Raised { error: value }
                } else {
                    Outcome::Returned { value }
                }
            });
            Answer {
                call: id,
                outcome,
                place: None,
            }
        };
        let hangs = |id| sent(id).is_some_and(|input| input.contains("hang"));
        match &call.step {
            Step::Answer { call, .. } if hangs(*call) => Reply::Answer(None),
            Step::Answer { call, .. } => Reply::Answer(Some(Box::new(answer(*call)))),
            Step::Stream(request) => {
                let data: &[u8] = match request.offset {
                    0 => b"1\n\"t",
                    4 => b"wo\"\n",
                    _ => b"",
                };
                let ended = data.is_empty() && !hangs(request.call);
                Reply::Stream(StreamPage {
                    attempt: None,
                    offset: request.offset + len_u64(data.len()),
                    data: data.to_vec(),
                    ended: ended.then(|| answer(request.call)),
                })
            }
            _ => Reply::Done,
        }
    }

    async fn until_cancelled(&self) {
        while !lock(&self.steps)
            .iter()
            .any(|call| matches!(call.step, Step::Cancel { .. }))
        {
            time::sleep(Duration::from_millis(2)).await;
        }
    }
}

struct Counted(Arc<AtomicU32>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Upstream for Fake {
    fn table(&self) -> watch::Receiver<Arc<Table>> {
        self.table.subscribe()
    }

    fn connect(&self, backend: Endpoint, _port: NonZeroU16) -> Connecting<'_> {
        Box::pin(async move {
            self.connects.fetch_add(1, Ordering::SeqCst);
            if lock(&self.full).contains(&backend.attempt) {
                return Ok(Connected::Full);
            }

            let number = lock(&self.replicas)
                .get(&backend.attempt)
                .copied()
                .ok_or_else(|| Error::denied("the replica is gone"))?;
            let (near, far) = io::duplex(1 << 16);
            let (released, held) = (Arc::clone(&self.released), Arc::clone(&self.held));
            tokio::spawn(async move {
                let (reader, writer) = io::split(far);
                let service = service_fn(move |request| {
                    let (released, held) = (Arc::clone(&released), Arc::clone(&held));
                    async move { Ok::<_, hyper::Error>(echo(number, &released, &held, request).await) }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(Framed::new(reader, writer)), service)
                    .await;
            });
            Ok(Connected::Open(Box::new(near)))
        })
    }

    fn is_far(&self, node: NodeId) -> bool {
        lock(&self.far).contains(&node)
    }

    fn connect_durable(&self, owner: Endpoint, call: ObjectCall) -> Connecting<'_> {
        Box::pin(async move {
            let generation = call.generation;
            lock(&self.durables).push((owner, call));
            if lock(&self.moved).contains(&generation) {
                return Ok(Connected::Moved);
            }

            let (near, far) = io::duplex(1 << 16);
            let (released, held) = (Arc::clone(&self.released), Arc::clone(&self.held));
            tokio::spawn(async move {
                let (reader, writer) = io::split(far);
                let service = service_fn(move |request| {
                    let (released, held) = (Arc::clone(&released), Arc::clone(&held));
                    async move { Ok::<_, hyper::Error>(echo(0, &released, &held, request).await) }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(Framed::new(reader, writer)), service)
                    .await;
            });
            Ok(Connected::Open(Box::new(near)))
        })
    }

    fn wait(&self, _workload: WorkloadId) -> Waiting {
        self.waiting.fetch_add(1, Ordering::SeqCst);
        Box::new(Counted(Arc::clone(&self.waiting)))
    }

    fn used(&self, route: RouteId, used: Used) {
        let mut total = lock(&self.used);
        let total = total.entry(route).or_default();
        total.requests += used.requests;
        total.bytes += used.bytes;
    }

    fn answered(&self, route: RouteId, status: u16, _: Duration) {
        *lock(&self.answers).entry((route, status)).or_default() += 1;
    }

    fn call(&self, call: RouteCall) -> Calling<'_> {
        Box::pin(async move {
            time::sleep(Duration::from_millis(1)).await;
            Ok(self.step(call))
        })
    }

    fn open_api(&self, host: String, client: IpAddr, origin: String) -> Opening<'_> {
        Box::pin(async move {
            lock(&self.apis).push((host, client, origin));
            let (near, far) = io::duplex(1 << 16);
            tokio::spawn(async move {
                let service = service_fn(|request| async { Ok::<_, hyper::Error>(api(request)) });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(far), service)
                    .with_upgrades()
                    .await;
            });
            Ok(Box::new(near) as Attachment)
        })
    }

    fn enter(&self, host: String, ticket: String) -> Entering<'_> {
        Box::pin(async move { Ok(lock(&self.tickets).remove(&(host, ticket))) })
    }

    fn challenge(&self, host: String) -> Challenging<'_> {
        Box::pin(async move { Ok(lock(&self.challenges).get(&host).cloned()) })
    }

    fn certificates(&self) -> watch::Receiver<Arc<Managed>> {
        self.managed.subscribe()
    }

    fn sync_certificates(&self) -> Syncing<'_> {
        Box::pin(async { Ok(()) })
    }
}

async fn echo(
    number: u32,
    released: &Notify,
    held: &AtomicU32,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let (parts, body) = request.into_parts();
    let size = body.collect().await.map_or(0, |body| body.to_bytes().len());
    if parts.uri.path() == "/hold" {
        held.fetch_add(1, Ordering::SeqCst);
        released.notified().await;
    }

    let mut text = format!("replica {number}\n{} {}\n", parts.method, parts.uri);
    for (name, value) in &parts.headers {
        let value = String::from_utf8_lossy(value.as_bytes());
        text.extend([name.as_str(), ": ", &*value, "\n"]);
    }
    text.extend(["body ", &size.to_string(), "\n"]);
    Response::new(Full::new(text.into()))
}

// The API answers with the request's headers, and echoes what an upgraded
// connection carries.
fn api(mut request: Request<Incoming>) -> Response<Full<Bytes>> {
    if hop::take_upgrade(request.headers_mut()).is_some() {
        let upgraded = upgrade::on(&mut request);
        tokio::spawn(async move {
            if let Ok(upgraded) = upgraded.await {
                let (mut reader, mut writer) = io::split(TokioIo::new(upgraded));
                let _ = io::copy(&mut reader, &mut writer).await;
            }
        });
        return net::switching_protocols("capsid-exec");
    }

    let mut text = format!("api\n{} {}\n", request.method(), request.uri());
    for (name, value) in request.headers() {
        let value = String::from_utf8_lossy(value.as_bytes());
        text.extend([name.as_str(), ": ", &*value, "\n"]);
    }
    Response::new(Full::new(text.into()))
}

struct World {
    edge: Edge,

    fake: Arc<Fake>,

    project: ProjectId,
}

impl World {
    async fn create(replicas: u32, limits: Limits) -> Result<Self> {
        Self::listening(replicas, limits, None, false).await
    }

    async fn listening(
        replicas: u32,
        limits: Limits,
        certificates: Option<PathBuf>,
        acme: bool,
    ) -> Result<Self> {
        let project = ProjectId::new();
        let backends: Vec<Endpoint> = (0..replicas).map(|_| endpoint()).collect();
        let numbered = backends.iter().map(|backend| backend.attempt).zip(0..);
        let route = TableRoute {
            id: RouteId::new(),
            project,
            name: "web".parse()?,
            host: "web.example".into(),
            path: "/".into(),
            access: Access::Key,
            sticky_header: Some("x-conversation".into()),
            limits,
            spent: false,
            to: Destination::Service {
                workload: WorkloadId::new(),
                port: NonZeroU16::MIN,
                backends: backends.clone(),
                canary: None,
                wakes: true,
                script: None,
            },
        };
        let open = TableRoute {
            id: RouteId::new(),
            name: "open".parse()?,
            host: "open.example".into(),
            access: Access::Public,
            ..route.clone()
        };
        let foreign = TableRoute {
            id: RouteId::new(),
            project: ProjectId::new(),
            host: "other.example".into(),
            ..route.clone()
        };
        let function = TableRoute {
            id: RouteId::new(),
            name: "say".parse()?,
            host: "say.example".into(),
            path: "/say".into(),
            to: Destination::Function {
                function: FunctionId::new(),
            },
            ..route.clone()
        };
        let api = TableRoute {
            id: RouteId::new(),
            name: "api".parse()?,
            host: "api.example".into(),
            access: Access::Public,
            sticky_header: None,
            to: Destination::Api,
            ..route.clone()
        };
        let table = Table {
            routes: vec![route.clone(), open, foreign, function, api],
            keys: [(digest(SECRET), key(project, KeyGrant::default())?)].into(),
            ..Table::default()
        };
        let fake = Arc::new(Fake {
            table: watch::Sender::new(Arc::new(table)),
            replicas: Mutex::new(numbered.collect()),
            connects: AtomicU32::new(0),
            released: Arc::default(),
            held: Arc::default(),
            waiting: Arc::default(),
            full: Mutex::default(),
            far: Mutex::default(),
            steps: Mutex::default(),
            used: Mutex::default(),
            answers: Mutex::default(),
            durables: Mutex::default(),
            moved: Mutex::default(),
            challenges: Mutex::default(),
            tickets: Mutex::default(),
            managed: watch::Sender::new(Arc::default()),
            apis: Mutex::default(),
        });
        let listen = Listen {
            address: "127.0.0.1:0".parse()?,
            certificates,
            acme,
            behind_tls: false,
            shared: true,
        };
        let upstream: Arc<dyn Upstream> = Arc::<Fake>::clone(&fake);
        Ok(Self {
            edge: Edge::start(&listen, upstream).await?,
            fake,
            project,
        })
    }

    fn change(&self, change: impl FnOnce(&mut Table)) {
        self.fake
            .table
            .send_modify(|table| change(Arc::make_mut(table)));
    }

    async fn open(&self, request: &str) -> Result<TcpStream> {
        let mut stream = TcpStream::connect(self.edge.address()).await?;
        stream.write_all(request.as_bytes()).await?;
        Ok(stream)
    }

    async fn send(&self, request: &str) -> Result<String> {
        read(self.open(request).await?).await
    }

    async fn get(&self, host: &str, path: &str, headers: &str) -> Result<String> {
        self.send(&get(host, path, headers)).await
    }

    // The number of the replica that answers.
    async fn reached(&self, headers: &str) -> Result<u32> {
        let answer = self.get("open.example", "/", headers).await?;
        let number = answer
            .lines()
            .find_map(|line| line.strip_prefix("replica "))
            .ok_or_else(|| answer.clone())?;
        Ok(number.parse()?)
    }

    // Other edges take every slot of these replicas.
    fn fill(&self, numbers: &[u32]) {
        *lock(&self.fake.full) = lock(&self.fake.replicas)
            .iter()
            .filter(|(_, number)| numbers.contains(number))
            .map(|(attempt, _)| *attempt)
            .collect();
    }

    async fn until_held(&self, count: u32) {
        while self.fake.held.load(Ordering::SeqCst) != count {
            time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn until_waiting(&self, count: u32) {
        while self.fake.waiting.load(Ordering::SeqCst) != count {
            time::sleep(Duration::from_millis(2)).await;
        }
    }
}

fn get(host: &str, path: &str, headers: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nhost: {host}\r\nconnection: close\r\n{headers}\r\n")
}

async fn read(mut stream: TcpStream) -> Result<String> {
    let mut answer = String::new();
    time::timeout(Duration::from_secs(10), stream.read_to_string(&mut answer)).await??;
    Ok(answer)
}

fn endpoint() -> Endpoint {
    Endpoint {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        node: NodeId::new(),
    }
}

fn digest(secret: &str) -> String {
    ContentDigest::of(secret.as_bytes()).hex().to_owned()
}

fn key(project: ProjectId, grant: KeyGrant) -> Result<TableKey> {
    Ok(TableKey {
        id: ApiKeyId::new(),
        project,
        name: "app".parse()?,
        grant,
    })
}

fn bearer(secret: &str) -> String {
    format!("authorization: Bearer {secret}\r\n")
}

fn status(answer: &str) -> &str {
    answer.get(9..12).unwrap_or(answer)
}

#[tokio::test]
async fn test_a_route_lets_in_only_keys_of_its_project() -> Result {
    assert!(SECRET.starts_with(KEY_PREFIX));
    let world = World::create(1, Limits::default()).await?;
    let good = bearer(SECRET);
    let answer = world.get("web.example", "/a?b=c", &good).await?;
    assert_eq!(status(&answer), "200", "{answer}");
    assert!(answer.contains("GET /a?b=c\n"), "{answer}");
    assert!(answer.contains("capsid-caller: key=app\n"), "{answer}");
    assert!(!answer.contains("authorization"), "{answer}");

    for (host, headers) in [
        ("web.example", String::new()),
        ("web.example", bearer("csk_wrong")),
        ("web.example", bearer("not.a.token")),
        ("web.example", format!("{good}{good}")),
        ("other.example", good.clone()),
    ] {
        let answer = world.get(host, "/", &headers).await?;
        assert_eq!(status(&answer), "401", "{host} {headers}: {answer}");
    }
    let nowhere = world.get("nowhere.example", "/", &good).await?;
    assert_eq!(status(&nowhere), "404");

    // A removed key stops with the next table.
    world.change(|table| table.keys.clear());
    let answer = world.get("web.example", "/", &good).await?;
    assert_eq!(status(&answer), "401");
    Ok(())
}

#[tokio::test]
async fn test_a_key_has_routes_and_a_rate() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let narrow = KeyGrant {
        routes: ["open".parse()?].into(),
        ..KeyGrant::default()
    };
    let slow = KeyGrant {
        requests_per_minute: 1.try_into().ok(),
        ..KeyGrant::default()
    };
    let (narrow, slow) = (key(world.project, narrow)?, key(world.project, slow)?);
    world.change(|table| {
        table.keys.insert(digest("csk_narrow"), narrow);
        table.keys.insert(digest("csk_slow"), slow);
    });
    let refused = world.get("web.example", "/", &bearer("csk_narrow")).await?;
    assert_eq!(status(&refused), "401");
    let first = world.get("web.example", "/", &bearer("csk_slow")).await?;
    assert_eq!(status(&first), "200");
    let second = world.get("web.example", "/", &bearer("csk_slow")).await?;
    assert_eq!(status(&second), "429");
    Ok(())
}

#[tokio::test]
async fn test_a_public_route_keeps_the_services_own_credentials() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let own = bearer("the-services-own");
    let forged = "Capsid-Caller: key=admin\r\ncapsid_caller: key=admin\r\nx-forwarded-for: 1.1.1.1\r\nforwarded: for=1.1.1.1\r\n";
    let answer = world
        .get("open.example", "/", &format!("{own}{forged}"))
        .await?;
    assert_eq!(status(&answer), "200", "{answer}");
    assert!(answer.contains("authorization: Bearer the-services-own\n"));
    assert!(!answer.contains("admin"), "{answer}");
    assert!(!answer.contains("1.1.1.1"), "{answer}");
    assert!(answer.contains("x-forwarded-for: 127.0.0.1\n"), "{answer}");
    Ok(())
}

#[tokio::test]
async fn test_the_api_gets_requests_as_the_client_wrote_them_but_never_delegates() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let headers = format!(
        "{}x-capsid-api: 9\r\nx-capsid-project: acme\r\nx-capsid-attachment-route: 1\r\n",
        bearer("ses_secret")
    );
    let answer = world
        .get("api.example", "/v1/instances?all=1", &headers)
        .await?;
    assert_eq!(status(&answer), "200", "{answer}");
    assert!(
        answer.contains("api\nGET /v1/instances?all=1\n"),
        "{answer}"
    );
    assert!(
        answer.contains("authorization: Bearer ses_secret\n"),
        "{answer}"
    );
    assert!(answer.contains("x-capsid-api: 9\n"), "{answer}");
    assert!(answer.contains("x-capsid-project: acme\n"), "{answer}");
    assert!(answer.contains("host: api.example\n"), "{answer}");
    assert!(!answer.contains("attachment-route"), "{answer}");
    assert_eq!(
        *lock(&world.fake.apis),
        [(
            "api.example".to_owned(),
            IpAddr::from([127, 0, 0, 1]),
            "http://api.example".to_owned(),
        )]
    );
    Ok(())
}

#[tokio::test]
async fn test_an_upgraded_api_request_carries_bytes_both_ways() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let mut stream = world
        .open("GET /v1/exec HTTP/1.1\r\nhost: api.example\r\nconnection: upgrade\r\nupgrade: capsid-exec\r\n\r\n")
        .await?;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).await?;
        head.push(byte[0]);
    }
    let head = String::from_utf8(head)?;
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    assert!(head.contains("upgrade: capsid-exec"), "{head}");
    stream.write_all(b"ping").await?;
    let mut echoed = [0; 4];
    time::timeout(Duration::from_secs(10), stream.read_exact(&mut echoed)).await??;
    assert_eq!(&echoed, b"ping");
    Ok(())
}

// The web route for people, with Ana's pass to it and the claims it was made of.
async fn people() -> Result<(World, PassClaims, String)> {
    let world = World::create(1, Limits::default()).await?;
    let signer = generate_token_key()?;
    let now = UnixMillis::now();
    let claims = PassClaims {
        jti: PassId::new(),
        aud: "web.example".into(),
        iat: now.as_secs(),
        exp: now.as_secs() + 60,
        project: world.project,
        principal: Principal::Person {
            provider: OidcId::new(),
            provider_name: "okta".into(),
            name: "ana@acme.example".into(),
            session: SessionId::new(),
        },
    };
    let pass = sign_pass(&signer.private, "k1", &claims)?;
    let keys = vec![
        jwk("k1", &signer.public)?,
        jwk("k2", &generate_token_key()?.public)?,
    ];
    world.change(|table| {
        table.routes[0].access = Access::People;
        table.routes[2].access = Access::People;
        table.identity = Jwks { keys };
    });
    Ok((world, claims, pass))
}

#[tokio::test]
async fn test_a_pass_opens_the_routes_for_people_of_its_host() -> Result {
    let (world, claims, pass) = people().await?;
    let cookie = format!("cookie: a=1; capsid={pass}; b=2\r\ncookie: capsidal=3\r\n");
    let answer = world.get("web.example", "/a", &cookie).await?;
    assert_eq!(status(&answer), "200", "{answer}");
    assert!(
        answer.contains("capsid-caller: person=ana@acme.example\n"),
        "{answer}"
    );
    assert!(
        answer.contains("cookie: a=1; b=2\ncookie: capsidal=3\n"),
        "{answer}"
    );
    assert!(!answer.contains(&pass), "{answer}");
    // Keys still work, for programs.
    let answer = world.get("web.example", "/", &bearer(SECRET)).await?;
    assert_eq!(status(&answer), "200", "{answer}");

    // A public route on any host never sees the pass either.
    let answer = world.get("open.example", "/", &cookie).await?;
    assert_eq!(status(&answer), "200", "{answer}");
    assert!(!answer.contains(&pass), "{answer}");

    let forged = format!("cookie: capsid={pass}x\r\n");
    for (host, headers) in [
        ("other.example", cookie.as_str()),
        ("web.example", forged.as_str()),
        ("web.example", ""),
    ] {
        let answer = world.get(host, "/", headers).await?;
        assert_eq!(status(&answer), "401", "{host} {headers}: {answer}");
        assert!(answer.contains("application/json"), "{answer}");
    }

    world.change(|table| {
        table.withdrawn.insert(claims.jti);
    });
    let answer = world.get("web.example", "/", &cookie).await?;
    assert_eq!(status(&answer), "401", "{answer}");
    world.change(|table| {
        table.withdrawn.clear();
        table.routes[0].access = Access::Key;
    });
    let answer = world.get("web.example", "/", &cookie).await?;
    assert_eq!(status(&answer), "401", "{answer}");
    Ok(())
}

#[tokio::test]
async fn test_a_page_of_another_host_only_reads_with_a_persons_pass() -> Result {
    let (world, _, pass) = people().await?;
    let send = |method: &str, origin: &str, more: &str| {
        format!(
            "{method} / HTTP/1.1\r\nhost: web.example:8443\r\nconnection: close{more}\r\ncookie: capsid={pass}\r\norigin: {origin}\r\n\r\n"
        )
    };
    let own = "http://web.example:8443";
    let upgrade = ", upgrade\r\nupgrade: websocket";
    for (request, expected) in [
        (send("POST", own, ""), "200"),
        (send("GET", own, upgrade), "200"),
        (send("GET", "http://evil.example", ""), "200"),
        (send("POST", "http://evil.example", ""), "403"),
        (send("POST", "http://web.example:9000", ""), "403"),
        (send("POST", "https://web.example:8443", ""), "403"),
        (send("POST", "null", ""), "403"),
        (send("GET", "http://evil.example", upgrade), "403"),
    ] {
        let answer = world.send(&request).await?;
        assert_eq!(status(&answer), expected, "{request}: {answer}");
    }
    Ok(())
}

#[tokio::test]
async fn test_a_ticket_turns_into_a_cookie_once() -> Result {
    let (world, claims, pass) = people().await?;
    let entered = Entered {
        pass: pass.clone(),
        expires_at: UnixMillis::from_secs(claims.exp),
        path: "/a?b=c".into(),
    };
    lock(&world.fake.tickets).insert(("web.example".into(), "good".into()), entered);
    let enter = "/.capsid/enter?ticket=good";
    // The path means nothing on a host without a route for people.
    let answer = world.get("open.example", enter, "").await?;
    assert!(
        answer.contains("GET /.capsid/enter?ticket=good\n"),
        "{answer}"
    );

    let answer = world.get("web.example", enter, "").await?;
    assert_eq!(status(&answer), "303", "{answer}");
    assert!(answer.contains("location: /a?b=c\r\n"), "{answer}");
    let cookie = format!("set-cookie: capsid={pass}; Path=/; Max-Age=");
    assert!(answer.contains(&cookie), "{answer}");
    assert!(answer.contains("; HttpOnly; SameSite=Lax\r\n"), "{answer}");

    for again in [enter, "/.capsid/enter", "/.capsid/enter?ticket="] {
        let answer = world.get("web.example", again, "").await?;
        assert_eq!(status(&answer), "403", "{answer}");
        assert!(!answer.contains("set-cookie"), "{answer}");
    }
    Ok(())
}

#[tokio::test]
async fn test_a_browser_without_a_pass_learns_how_to_get_one() -> Result {
    let (world, _, _) = people().await?;
    let browser = "accept: text/html,*/*;q=0.8\r\n";
    let answer = world
        .get("web.example:8443", "/a?b='$(id)'&c=d", browser)
        .await?;
    assert_eq!(status(&answer), "401", "{answer}");
    assert!(
        answer.contains("capsid open 'http://web.example:8443/a?b=%27$(id)%27&amp;c=d'</pre>"),
        "{answer}"
    );
    Ok(())
}

#[tokio::test]
async fn test_a_request_that_could_mean_two_things_is_refused() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let requests = [
        "GET / HTTP/1.1\r\nhost: open.example\r\nhost: web.example\r\n\r\n".to_owned(),
        "GET http://web.example/ HTTP/1.1\r\nhost: open.example\r\n\r\n".to_owned(),
        "GET / HTTP/1.1\r\n\r\n".to_owned(),
        "GET / HTTP/1.0\r\nhost: open.example\r\n\r\n".to_owned(),
        "CONNECT open.example:80 HTTP/1.1\r\nhost: open.example\r\n\r\n".to_owned(),
        get("open.example", "/a/../b", ""),
        get("open.example", "/a%2fb", ""),
        get("open.example", "/", "connection: host\r\n"),
        get(
            "open.example",
            "/",
            "connection: upgrade\r\nupgrade: h2c\r\nhttp2-settings: AAAA\r\n",
        ),
        "POST / HTTP/1.1\r\nhost: open.example\r\ncontent-length: 1\r\ncontent-length: 2\r\n\r\nab"
            .to_owned(),
    ];
    for request in requests {
        let answer = world.send(&request).await?;
        assert!(
            answer.starts_with("HTTP/1.") && status(&answer) == "400",
            "{request}: {answer}"
        );
    }

    // A length beside chunks is the way to smuggle a second request. The edge
    // writes the framing itself, so the replica sees one.
    let both = "POST /one HTTP/1.1\r\nhost: open.example\r\nconnection: close\r\ncontent-length: 4\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\nGET /two HTTP/1.1\r\nhost: web.example\r\n\r\n";
    let answer = world.send(both).await?;
    assert!(!answer.contains("/two"), "{answer}");
    let large = format!("x-large: {}\r\n", "a".repeat(64 * 1024));
    let answer = world.get("open.example", "/", &large).await?;
    assert_eq!(status(&answer), "431", "{answer}");
    Ok(())
}

#[tokio::test]
async fn test_a_body_streams_up_to_its_limit() -> Result {
    let limits = Limits {
        body_mib: 1,
        ..Limits::default()
    };
    let world = World::create(1, limits).await?;
    let post = |length: usize| {
        format!(
            "POST / HTTP/1.1\r\nhost: open.example\r\nconnection: close\r\ncontent-length: {length}\r\n\r\n"
        )
    };
    let mib = 1 << 20;
    let answer = world.send(&(post(mib) + &"a".repeat(mib))).await?;
    assert!(
        answer.contains(&format!("body {mib}\n")),
        "{}",
        status(&answer)
    );
    assert_eq!(status(&world.send(&post(mib + 1)).await?), "413");

    let mut chunked = world
        .open("POST / HTTP/1.1\r\nhost: open.example\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n")
        .await?;
    let chunk = format!("{:x}\r\n{}\r\n", mib / 2, "a".repeat(mib / 2));
    for _ in 0..3 {
        // The edge may have answered already.
        let _ = chunked.write_all(chunk.as_bytes()).await;
    }
    let mut answer = [0; 12];
    chunked.read_exact(&mut answer).await?;
    assert_eq!(&answer[9..], b"413");
    Ok(())
}

#[tokio::test]
async fn test_a_replica_gets_no_more_than_its_limit_and_the_rest_wait() -> Result {
    let limits = Limits {
        max_concurrency: 1,
        max_waiting: 1,
        ..Limits::default()
    };
    let world = World::create(2, limits).await?;
    let hold = get("open.example", "/hold", "");
    let first = world.open(&hold).await?;
    let second = world.open(&hold).await?;
    world.until_held(2).await;
    let third = world.open(&get("open.example", "/third", "")).await?;
    world.until_waiting(1).await;
    let fourth = world.get("open.example", "/", "").await?;
    assert_eq!(status(&fourth), "503", "{fourth}");

    world.fake.released.notify_one();
    let third = read(third).await?;
    assert!(third.contains("GET /third\n"), "{third}");
    world.until_waiting(0).await;
    world.fake.released.notify_one();
    let mut replicas =
        [read(first).await?, read(second).await?].map(|answer| answer.contains("replica 0\n"));
    replicas.sort_unstable();
    assert_eq!(replicas, [false, true]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_request_tries_a_full_replica_again_only_after_a_while() -> Result {
    let world = World::create(1, Limits::default()).await?;
    world.fill(&[0]);
    let route = world.fake.table.borrow().routes[0].clone();
    let patience = RETRY_INTERVAL * 10;
    let refused = Admission::default()
        .enter(&*world.fake, &route, None, Some(Instant::now() + patience))
        .await;
    assert!(matches!(refused, Err(Refusal::TimedOut)));
    assert!(world.fake.connects.load(Ordering::SeqCst) <= 11);
    Ok(())
}

#[tokio::test]
async fn test_a_client_that_leaves_frees_its_slot() -> Result {
    let limits = Limits {
        max_concurrency: 1,
        ..Limits::default()
    };
    let world = World::create(1, limits).await?;
    let gone = world.open(&get("open.example", "/hold", "")).await?;
    world.until_held(1).await;
    drop(gone);
    let next = world.get("open.example", "/next", "").await?;
    assert_eq!(status(&next), "200", "{next}");
    Ok(())
}

#[tokio::test]
async fn test_silence_ends_a_request() -> Result {
    let limits = Limits {
        max_concurrency: 1,
        idle_timeout_ms: 200,
        ..Limits::default()
    };
    let world = World::create(1, limits).await?;
    let started = Instant::now();
    let silent = world.get("open.example", "/hold", "").await?;
    assert_eq!(status(&silent), "504", "{silent}");
    assert!(started.elapsed() < Duration::from_secs(5));
    let next = world.get("open.example", "/", "").await?;
    assert_eq!(status(&next), "200", "{next}");
    Ok(())
}

#[tokio::test]
async fn test_a_request_waits_for_a_replica_to_start() -> Result {
    let world = World::create(0, Limits::default()).await?;
    let waiting = world.open(&get("open.example", "/", "")).await?;
    world.until_waiting(1).await;
    let backend = endpoint();
    lock(&world.fake.replicas).insert(backend.attempt, 7);
    world.change(|table| {
        for route in &mut table.routes {
            if let Destination::Service { backends, .. } = &mut route.to {
                backends.push(backend);
            }
        }
    });
    let answer = read(waiting).await?;
    assert!(answer.contains("replica 7\n"), "{answer}");

    // A service that can't be woken answers at once.
    world.change(|table| {
        for route in &mut table.routes {
            if let Destination::Service {
                backends, wakes, ..
            } = &mut route.to
            {
                backends.clear();
                *wakes = false;
            }
        }
    });
    let answer = world.get("open.example", "/", "").await?;
    assert_eq!(status(&answer), "503");
    Ok(())
}

#[tokio::test]
async fn test_a_conversation_stays_at_its_replica_while_that_has_room() -> Result {
    let world = World::create(4, Limits::default()).await?;
    let header = "x-conversation: one\r\n";
    let home = world.reached(header).await?;
    for _ in 0..10 {
        assert_eq!(world.reached(header).await?, home);
    }

    // Another edge fills it.
    world.fill(&[home]);
    assert_ne!(world.reached(header).await?, home);
    Ok(())
}

#[tokio::test]
async fn test_a_request_goes_to_another_region_only_if_it_must() -> Result {
    let world = World::create(4, Limits::default()).await?;
    let mut far = None;
    world.change(|table| {
        for route in &mut table.routes {
            if let Destination::Service { backends, .. } = &mut route.to {
                lock(&world.fake.far).extend(backends[2..].iter().map(|backend| backend.node));
                far = Some(backends[3].instance);
            }
        }
    });
    let mut reached = BTreeSet::new();
    for number in 0..20 {
        let header = format!("x-conversation: {number}\r\n");
        let home = world.reached(&header).await?;
        assert_eq!(world.reached(&header).await?, home);
        reached.extend([home, world.reached("").await?]);
    }
    assert_eq!(reached, [0, 1].into());

    world.fill(&[0]);
    assert_eq!(world.reached("").await?, 1);
    world.fill(&[0, 1]);
    assert!(world.reached("x-conversation: one\r\n").await? > 1);

    // An update gets its share of requests from everywhere.
    world.fill(&[]);
    world.change(|table| {
        for route in &mut table.routes {
            if let Destination::Service { canary, .. } = &mut route.to {
                *canary = Some(Canary {
                    percent: 100,
                    backends: far.into_iter().collect(),
                });
            }
        }
    });
    assert_eq!(world.reached("").await?, 3);
    Ok(())
}

fn post(path: &str, headers: &str, body: &str) -> String {
    format!(
        "POST {path} HTTP/1.1\r\nhost: say.example\r\nauthorization: Bearer {SECRET}\r\n\
         connection: close\r\ncontent-length: {}\r\n{headers}\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn test_a_request_calls_a_function_and_gets_what_it_returns() -> Result {
    let world = World::create(0, Limits::default()).await?;
    let said = world.send(&post("/say", "", r#"{"text":"hi"}"#)).await?;
    assert!(said.starts_with("HTTP/1.1 200"), "{said}");
    assert!(
        said.ends_with(r#"{"method":null,"kwargs":{"text":"hi"}}"#),
        "{said}"
    );
    let said = world.send(&post("/say/loud", "", "")).await?;
    assert!(said.ends_with(r#"{"method":"loud","kwargs":{}}"#), "{said}");

    let carried: Vec<Used> = lock(&world.fake.used).values().copied().collect();
    let bytes = (13 + 38) + 29;
    assert_eq!(carried, [Used { requests: 2, bytes }]);
    let answers: Vec<_> = lock(&world.fake.answers)
        .iter()
        .map(|((_, status), count)| (*status, *count))
        .collect();
    assert_eq!(answers, [(200, 2)]);

    let failed = world
        .send(&post("/say", "", r#"{"raise":"a secret"}"#))
        .await?;
    assert!(failed.starts_with("HTTP/1.1 500"), "{failed}");
    assert!(!failed.contains("a secret"), "{failed}");
    let wrong = world.send(&post("/say", "", "[1]")).await?;
    assert!(wrong.starts_with("HTTP/1.1 400"), "{wrong}");
    let unknown = world.get("say.example", "/say", "").await?;
    assert!(unknown.starts_with("HTTP/1.1 401"), "{unknown}");
    Ok(())
}

#[tokio::test]
async fn test_a_call_that_nobody_waits_for_is_read_later_by_its_caller() -> Result {
    let world = World::create(0, Limits::default()).await?;
    world.change(|table| {
        if let Ok(other) = key(world.project, KeyGrant::default()) {
            table.keys.insert(digest("csk_other"), other);
        }
    });
    let sent = world
        .send(&post("/say", "prefer: respond-async\r\n", r#"{"n":1}"#))
        .await?;
    assert!(sent.starts_with("HTTP/1.1 202"), "{sent}");
    let location = sent
        .lines()
        .find_map(|line| line.strip_prefix("location: "))
        .ok_or("no location")?;
    let read = |secret: &str| format!("authorization: Bearer {secret}\r\n");
    let found = world.get("say.example", location, &read(SECRET)).await?;
    assert!(
        found.ends_with(r#"{"method":null,"kwargs":{"n":1}}"#),
        "{found}"
    );
    let foreign = world
        .get("say.example", location, &read("csk_other"))
        .await?;
    assert!(foreign.starts_with("HTTP/1.1 404"), "{foreign}");
    Ok(())
}

#[tokio::test]
async fn test_a_stream_is_sent_as_events_and_cancelled_when_its_reader_leaves() -> Result {
    let world = World::create(0, Limits::default()).await?;
    let events = "accept: text/event-stream\r\n";
    let sent = world.send(&post("/say", events, "{}")).await?;
    assert!(sent.contains("content-type: text/event-stream"), "{sent}");
    assert!(sent.contains("data: 1\n\ndata: \"t"), "{sent}");
    assert!(sent.contains("wo\"\n\n"), "{sent}");

    let mut stream = world.open(&post("/say", events, r#"{"hang":1}"#)).await?;
    let mut start = [0; 16];
    stream.read_exact(&mut start).await?;
    drop(stream);
    time::timeout(Duration::from_secs(5), world.fake.until_cancelled()).await?;
    Ok(())
}

#[tokio::test]
async fn test_a_call_is_cancelled_when_its_client_leaves_or_waits_too_long() -> Result {
    let world = World::create(0, Limits::default()).await?;
    let stream = world.open(&post("/say", "", r#"{"hang":1}"#)).await?;
    while lock(&world.fake.steps).len() < 2 {
        time::sleep(Duration::from_millis(2)).await;
    }
    drop(stream);
    time::timeout(Duration::from_secs(5), world.fake.until_cancelled()).await?;

    let limits = Limits {
        idle_timeout_ms: 1_000,
        ..Limits::default()
    };
    let world = World::create(0, limits).await?;
    let late = world.send(&post("/say", "", r#"{"hang":1}"#)).await?;
    assert!(late.starts_with("HTTP/1.1 504"), "{late}");
    time::timeout(Duration::from_secs(5), world.fake.until_cancelled()).await?;
    Ok(())
}

#[tokio::test]
async fn test_requests_are_counted_until_the_budget_is_used_up() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let headers = format!("authorization: Bearer {SECRET}\r\ncontent-length: 3\r\n");
    let request = get("web.example", "/", &headers) + "abc";
    let answer = world.send(&request).await?;
    let (_, body) = answer.split_once("\r\n\r\n").ok_or("no body")?;
    let refused = world.get("web.example", "/", "").await?;
    assert!(refused.starts_with("HTTP/1.1 401"), "{refused}");
    let carried: Vec<Used> = lock(&world.fake.used).values().copied().collect();
    let bytes = 3 + len_u64(body.len());
    assert_eq!(carried, [Used { requests: 1, bytes }]);

    world.change(|table| {
        for route in &mut table.routes {
            route.spent = true;
        }
    });
    let spent = world.send(&request).await?;
    assert!(spent.starts_with("HTTP/1.1 429"), "{spent}");
    Ok(())
}

#[tokio::test]
async fn test_a_sandbox_calls_with_its_identity_made_for_the_host() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let key = generate_token_key()?;
    let keys = vec![jwk("k1", &key.public)?];
    world.change(|table| table.identity = Jwks { keys });
    let now = UnixMillis::now().as_secs();
    let instance = InstanceId::new();
    let token = |project, audience: &str| {
        let capsid = AttemptClaims {
            project,
            project_path: "acme".into(),
            workload: None,
            function: None,
            instance,
            instance_name: "worker".into(),
            attempt: AttemptId::new(),
            node: None,
        };
        let claims = Claims {
            iss: "https://issuer.example".into(),
            sub: capsid.spiffe_id("cluster.example"),
            aud: audience.into(),
            iat: now,
            nbf: now,
            exp: now + 600,
            jti: "1".into(),
            capsid,
        };
        sign_token(&key.private, "k1", &claims)
    };
    let call = async |token: String| -> Result<String> {
        let headers = format!("authorization: Bearer {token}\r\n");
        world.get("web.example", "/", &headers).await
    };
    let seen = call(token(world.project, "https://web.example")?).await?;
    assert!(seen.contains("capsid-caller: instance=worker"), "{seen}");
    assert!(!seen.contains("authorization"), "{seen}");
    for (project, audience) in [
        (world.project, "https://open.example"),
        (ProjectId::new(), "https://web.example"),
    ] {
        let refused = call(token(project, audience)?).await?;
        assert!(refused.starts_with("HTTP/1.1 401"), "{refused}");
    }
    Ok(())
}

// A route to a class of four shards at generation `generation`, each with
// its owner, whose wait for a moving shard is `wait_ms`.
fn rooms(
    template: &TableRoute,
    class: DurableClassId,
    owners: &[Endpoint],
    generation: u64,
    wait_ms: u64,
) -> Result<TableRoute> {
    Ok(TableRoute {
        id: RouteId::new(),
        name: "rooms".parse()?,
        host: "rooms.example".into(),
        path: "/rooms".into(),
        limits: Limits {
            wait_timeout_ms: wait_ms,
            ..Limits::default()
        },
        to: Destination::Durable {
            class,
            name: "rooms".parse()?,
            key: KeySource::Path,
            shards: owners
                .iter()
                .map(|owner| ShardRoute {
                    generation,
                    owner: Some(*owner),
                })
                .collect(),
        },
        ..template.clone()
    })
}

#[tokio::test]
async fn test_a_durable_route_sends_each_key_to_its_shards_owner() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let class = DurableClassId::new();
    let owners: Vec<Endpoint> = (0..4).map(|_| endpoint()).collect();
    let template = world.fake.table.borrow().routes[0].clone();
    let route = rooms(&template, class, &owners, 3, 60_000)?;
    let id = route.id;
    world.change(|table| table.routes.push(route));
    let good = bearer(SECRET);

    let answer = world
        .get("rooms.example", "/rooms/room-42/messages", &good)
        .await?;
    assert_eq!(status(&answer), "200", "{answer}");
    assert!(answer.contains("GET /rooms/room-42/messages\n"), "{answer}");
    let shard = shard_of("room-42", 4);
    let expected = ObjectCall {
        class,
        key: "room-42".to_owned(),
        shard,
        generation: 3,
    };
    assert_eq!(
        lock(&world.fake.durables).clone(),
        vec![(owners[usize::from(shard)], expected.clone())]
    );

    for path in ["/rooms", "/rooms/", "/rooms/bad:key"] {
        let refused = world.get("rooms.example", path, &good).await?;
        assert_eq!(status(&refused), "400", "{path}: {refused}");
    }

    // An owner that no longer has the shard holds the request until the
    // table names the new one.
    lock(&world.fake.moved).push(3);
    let mut stream = world
        .open(&get("rooms.example", "/rooms/room-42", &good))
        .await?;
    let waiting = tokio::spawn(async move {
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.map(|_| answer)
    });
    while lock(&world.fake.durables).len() < 2 {
        time::sleep(Duration::from_millis(2)).await;
    }
    let mut moved = owners.clone();
    moved[usize::from(shard)] = endpoint();
    let newer = TableRoute {
        id,
        ..rooms(&template, class, &moved, 4, 60_000)?
    };
    world.change(|table| {
        if let Some(route) = table.routes.iter_mut().find(|route| route.id == id) {
            *route = newer;
        }
    });
    let answer = waiting.await??;
    assert_eq!(status(&answer), "200", "{answer}");
    let last = lock(&world.fake.durables).last().cloned();
    assert_eq!(
        last,
        Some((
            moved[usize::from(shard)],
            ObjectCall {
                generation: 4,
                ..expected
            }
        ))
    );

    // Without an owner, a request waits as long as the route lets it, then
    // is refused with a time to try again.
    world.change(|table| {
        for route in &mut table.routes {
            if route.id == id {
                route.limits.wait_timeout_ms = 1_000;
                if let Destination::Durable { shards, .. } = &mut route.to {
                    for shard in shards {
                        shard.owner = None;
                    }
                }
            }
        }
    });
    let started = Instant::now();
    let refused = world.get("rooms.example", "/rooms/room-42", &good).await?;
    assert_eq!(status(&refused), "503", "{refused}");
    assert!(
        refused.to_ascii_lowercase().contains("retry-after"),
        "{refused}"
    );
    assert!(started.elapsed() >= Duration::from_millis(900));
    Ok(())
}

// Accepts any server certificate, so a test can look at what the edge sent.
#[derive(Debug)]
struct AnyCertificate;

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn client(roots: Option<&str>, alpn: &[u8]) -> Result<TlsConnector> {
    let builder = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()?;
    let mut config = match roots {
        Some(roots) => {
            let mut store = RootCertStore::empty();
            for root in certificates(roots)? {
                store.add(root)?;
            }
            builder.with_root_certificates(store).with_no_client_auth()
        }
        None => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AnyCertificate))
            .with_no_client_auth(),
    };
    config.alpn_protocols = vec![alpn.to_vec()];
    Ok(TlsConnector::from(Arc::new(config)))
}

// The certificate the edge presents for `host`, if the handshake succeeds.
async fn presented(world: &World, connector: &TlsConnector, host: &str) -> Result<Option<Vec<u8>>> {
    let stream = TcpStream::connect(world.edge.address()).await?;
    let name = ServerName::try_from(host.to_owned())?;
    let Ok(stream) = connector.connect(name, stream).await else {
        return Ok(None);
    };
    let (_, connection) = stream.get_ref();
    Ok(connection
        .peer_certificates()
        .and_then(|chain| chain.first())
        .map(|leaf| leaf.as_ref().to_vec()))
}

// A chain for `names` signed by a CA of its own, its key, and the CA's
// certificate.
fn chain(names: &[&str]) -> Result<(String, Vec<u8>, String)> {
    let (chain, key) = testing::chain(names, UnixMillis::now(), Duration::from_hours(1))?;
    let root = chain
        .rfind("-----BEGIN CERTIFICATE-----")
        .and_then(|start| chain.get(start..))
        .ok_or("no root")?
        .to_owned();
    Ok((chain, key.to_vec(), root))
}

async fn until_presented(world: &World, connector: &TlsConnector, host: &str) -> Result<Vec<u8>> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(leaf) = presented(world, connector, host).await? {
            return Ok(leaf);
        }
        if Instant::now() > deadline {
            return Err(format!("the edge never presented a certificate for {host}").into());
        }
        time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn test_an_acme_edge_serves_what_the_leader_gave_it() -> Result {
    let world = World::listening(1, Limits::default(), None, true).await?;
    assert!(world.edge.entrance().secure);
    let (issued, key, root) = chain(&["web.example"])?;
    world.fake.managed.send_replace(Arc::new(Managed::from([(
        "web.example".to_owned(),
        Arc::new(IssuedCertificate { chain: issued, key }),
    )])));
    let connector = client(Some(&root), b"http/1.1")?;
    until_presented(&world, &connector, "web.example").await?;
    assert!(
        presented(&world, &connector, "open.example")
            .await?
            .is_none()
    );
    let tls = world.edge.tls().ok_or("no TLS report")?;
    assert!(tls.acme && tls.covered.is_empty());
    Ok(())
}

#[tokio::test]
async fn test_a_challenge_hello_gets_the_challenge_certificate() -> Result {
    let world = World::listening(1, Limits::default(), None, true).await?;
    let digest = vec![9_u8; 32];
    lock(&world.fake.challenges).insert("web.example".to_owned(), digest.clone());
    let connector = client(None, ACME_TLS)?;
    let leaf = presented(&world, &connector, "web.example")
        .await?
        .ok_or("no challenge certificate")?;
    let mut carried = vec![0x04, 0x20];
    carried.extend(&digest);
    assert!(leaf.windows(carried.len()).any(|window| window == carried));
    // No challenge waits for this host.
    assert!(
        presented(&world, &connector, "open.example")
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn test_the_operators_certificate_wins_over_acme() -> Result {
    let directory = tempfile::tempdir()?;
    let (own, own_key, own_root) = chain(&["web.example"])?;
    fs::write(directory.path().join("site.crt"), own)?;
    fs::write(directory.path().join("site.key"), key_pem(&own_key)?)?;
    let world = World::listening(
        1,
        Limits::default(),
        Some(directory.path().to_owned()),
        true,
    )
    .await?;
    let (issued, acme_key, acme_root) = chain(&["web.example"])?;
    world.fake.managed.send_replace(Arc::new(Managed::from([(
        "web.example".to_owned(),
        Arc::new(IssuedCertificate {
            chain: issued,
            key: acme_key,
        }),
    )])));
    until_presented(
        &world,
        &client(Some(&own_root), b"http/1.1")?,
        "web.example",
    )
    .await?;
    assert!(
        presented(
            &world,
            &client(Some(&acme_root), b"http/1.1")?,
            "web.example"
        )
        .await?
        .is_none()
    );
    let tls = world.edge.tls().ok_or("no TLS report")?;
    assert_eq!(tls.covered, ["web.example".to_owned()].into());
    Ok(())
}

// Reads one answer off a connection that stays open.
async fn answer(stream: &mut TcpStream) -> Result<String> {
    let mut text = String::new();
    while !text.contains("\nbody ") {
        let mut bytes = [0; 4096];
        let read = time::timeout(Duration::from_secs(10), stream.read(&mut bytes)).await??;
        if read == 0 {
            break;
        }
        text.push_str(&String::from_utf8_lossy(&bytes[..read]));
    }
    Ok(text)
}

#[tokio::test]
async fn test_only_the_accept_loop_answers_a_probe() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let shared = world.edge.shared();
    let here = world.edge.address().ip();
    assert!(shared.accepts(here).await);

    // The kernel takes a connection to this one.
    let hanging = TcpListener::bind("127.0.0.1:0").await?;
    let upstream: Arc<dyn Upstream> = Arc::<Fake>::clone(&world.fake);
    let shared = SharedAddresses::new(hanging.local_addr()?.port(), false, upstream);
    assert!(!shared.accepts(here).await);
    Ok(())
}

#[tokio::test]
async fn test_clients_of_an_address_leave_once_they_have_their_answers() -> Result {
    let world = World::create(1, Limits::default()).await?;
    let shared = world.edge.shared();
    let here = world.edge.address().ip();
    shared.follow(&[(here, false)].into());
    let ask = |path: &str| format!("GET {path} HTTP/1.1\r\nhost: open.example\r\n\r\n");
    let mut idle = world.open(&ask("/")).await?;
    assert_eq!(status(&answer(&mut idle).await?), "200");
    let mut busy = world.open(&ask("/hold")).await?;
    world.until_held(1).await;
    assert_eq!(shared.connections(here), 2);
    assert!(shared.accepts(here).await);

    shared.follow(&[(here, true)].into());
    assert_eq!(answer(&mut idle).await?, "");
    world.fake.released.notify_one();
    let last = answer(&mut busy).await?;
    assert!(last.contains("connection: close"), "{last}");
    assert_eq!(answer(&mut busy).await?, "");

    // One that comes late still gets an answer.
    let mut late = world.open(&ask("/")).await?;
    assert_eq!(status(&answer(&mut late).await?), "200");
    assert_eq!(answer(&mut late).await?, "");
    while shared.connections(here) > 0 {
        time::sleep(Duration::from_millis(2)).await;
    }
    Ok(())
}
