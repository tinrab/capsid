// The connections between the programs of a simulated cluster. They take the
// same routes as those of a real one, and meet the same faults.

use std::{
    collections::BTreeMap,
    num::NonZeroU16,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use capsid_cluster::OpenPort;
use capsid_core::{Category, sync::lock};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{faults::CallFaults, leader::Answering};
use capsid_host::{net, with_deadline};
use capsid_model::{
    AttemptId,
    fault::Party,
    private_network::{ConnectRequest, Endpoint, Routes, Way},
    publication,
};
use capsid_protocol::forwarding::{self, CONNECT_TIMEOUT};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;

const MAX_CONNECTIONS: usize = 16_384;

// Where the ports of every program are, whichever worker runs it.
#[derive(Clone, Default)]
pub(crate) struct Ports(Arc<Mutex<BTreeMap<AttemptId, Reached>>>);

#[derive(Clone)]
struct Reached {
    // The name of the replica.
    name: String,

    socket: PathBuf,
}

impl Ports {
    pub(crate) fn add(&self, attempt: AttemptId, name: String, socket: PathBuf) {
        lock(&self.0).insert(attempt, Reached { name, socket });
    }

    pub(crate) fn remove(&self, attempt: AttemptId) {
        lock(&self.0).remove(&attempt);
    }

    fn attempt(&self, name: &str) -> Option<AttemptId> {
        lock(&self.0)
            .iter()
            .find(|(_, reached)| reached.name == name)
            .map(|(attempt, _)| *attempt)
    }

    // Takes connections from this machine to `port` of the replica that has
    // the name, whichever attempt runs then.
    pub(crate) async fn expose(self, listener: TcpListener, name: String, port: NonZeroU16) {
        net::serve_connections(
            listener,
            MAX_CONNECTIONS,
            CancellationToken::new(),
            "a connection to a simulated replica failed",
            move |mut stream: TcpStream| {
                let (ports, name) = (self.clone(), name.clone());
                async move {
                    let Some(attempt) = ports.attempt(&name) else {
                        return Ok(());
                    };
                    let mut opened = match ports.connect(attempt, port).await {
                        Ok(opened) => opened,
                        Err(error) => return expected(Err(error)),
                    };
                    // Either side may leave at any time.
                    let _ = net::relay_framed(&mut stream, &mut opened).await;
                    Ok::<_, Error>(())
                }
            },
        )
        .await;
    }

    pub(crate) async fn connect(&self, attempt: AttemptId, port: NonZeroU16) -> Result<UnixStream> {
        let socket = lock(&self.0)
            .get(&attempt)
            .map(|reached| reached.socket.clone())
            .ok_or_else(|| Error::busy("the sandbox runs no program"))?;
        with_deadline(CONNECT_TIMEOUT, "a connection to a program", async {
            let mut stream = UnixStream::connect(socket).await?;
            net::write_frame(&mut stream, &forwarding::Request::new(attempt, port)).await?;
            let opened: forwarding::Response = net::read_frame(&mut stream).await?;
            opened.verify(attempt).map_err(|error| {
                Error::busy("the program doesn't listen at that port").with_source(error)
            })?;
            Ok(stream)
        })
        .await?
    }
}

impl OpenPort for Ports {
    fn open(&self, attempt: AttemptId, port: NonZeroU16) -> Answering<'_, UnixStream> {
        Box::pin(self.connect(attempt, port))
    }
}

// What one worker carries of the private networks.
#[derive(Clone)]
pub(crate) struct Calls {
    ports: Ports,

    faults: CallFaults,

    routes: Arc<Mutex<Arc<Routes>>>,
}

impl Calls {
    pub(crate) fn new(ports: Ports, faults: CallFaults) -> Self {
        Self {
            ports,
            faults,
            routes: Arc::default(),
        }
    }

    pub(crate) fn route(&self, routes: Routes) {
        *lock(&self.routes) = Arc::new(routes);
    }

    pub(crate) async fn serve(self, listener: UnixListener) {
        net::serve_connections(
            listener,
            MAX_CONNECTIONS,
            CancellationToken::new(),
            "a call to a private service failed",
            move |stream| {
                let calls = self.clone();
                async move { expected(calls.carry(stream).await) }
            },
        )
        .await;
    }

    async fn carry(&self, mut stream: UnixStream) -> Result<()> {
        let source: ConnectRequest = net::read_frame(&mut stream).await?;
        let routes = Arc::clone(&lock(&self.routes));
        let way = routes
            .call(&source)
            .ok_or_else(|| Error::denied("the caller has no route to that service"))?;
        let (mut remote, backend) = self.reach(&way, &source).await?;
        net::write_frame(
            &mut stream,
            &forwarding::Response::new(source.attempt, true),
        )
        .await?;
        let (caller, called) = parties(&source, backend);
        tokio::select! {
            // Either side may leave at any time.
            _ = net::relay_held(&mut stream, &mut remote, || {
                self.faults.hold(caller, called)
            }) => {}
            () = self.faults.cut(caller, called) => {}
        }
        Ok(())
    }

    // Tries the backends from a random one onward.
    async fn reach(
        &self,
        way: &Way<'_>,
        source: &ConnectRequest,
    ) -> Result<(UnixStream, Endpoint)> {
        let backends = publication::ordered(
            way.backends.clone(),
            publication::random_turn(),
            None,
            |_| false,
        );
        let mut failure = Error::busy("the service has no ready replica");
        for backend in backends {
            let (caller, called) = parties(source, backend);
            if self.faults.cuts(caller, called) {
                failure = Error::busy("a fault partitions the caller from the service");
                continue;
            }

            match self.ports.connect(backend.attempt, source.port).await {
                Ok(stream) => return Ok((stream, backend)),
                Err(error) => failure = error,
            }
        }
        Err(failure)
    }
}

// A replica that starts or has ended, and a fault, cut connections all the
// time.
fn expected(carried: Result<()>) -> Result<()> {
    match carried {
        Err(error)
            if matches!(
                error.category(),
                Category::Busy | Category::NotFound | Category::TimedOut
            ) =>
        {
            Ok(())
        }
        carried => carried,
    }
}

fn parties(source: &ConnectRequest, backend: Endpoint) -> (Party, Party) {
    (
        Party::Instance(source.instance),
        Party::Instance(backend.instance),
    )
}
