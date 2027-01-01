use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_identity::{Certificate, Credentials, Info, MemberInfo};
use capsid_model::cluster::Role;
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned};

use crate::{
    BindRequest, Binding, Check, Enrollment, HostEnrollment, LateRenewal, Link, Renewal, Route,
    relay::{RelayAssignment, RelayPoll},
    sessions::{Ack, Connect, Connected, Disconnect, Heartbeat},
};

// A request a member sends a controller, tied to its route and the reply the
// controller answers it with.
pub trait Call: Serialize {
    type Reply: DeserializeOwned;

    fn route(&self) -> Route;
}

// A request on the route of the sending node's role.
pub trait NodeCall: Serialize {
    type Reply: DeserializeOwned;

    fn route(role: Role) -> Route;
}

// A node-credential request with the role whose route it takes; it is sent
// as the request alone.
pub struct AsNode<'a, T> {
    pub role: Role,

    pub request: &'a T,
}

impl<T: Serialize> Serialize for AsNode<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.request.serialize(serializer)
    }
}

impl<T: NodeCall> Call for AsNode<'_, T> {
    type Reply = T::Reply;

    fn route(&self) -> Route {
        T::route(self.role)
    }
}

// Asks for the membership the controllers record for the calling node.
#[derive(Serialize, Deserialize)]
pub struct IdentityQuery;

pub async fn call<C: Call>(
    root: &StateRoot,
    info: &Info,
    credentials: Option<Credentials<'_>>,
    call: &C,
) -> Result<C::Reply> {
    Link::new(root.clone()).call(info, credentials, call).await
}

macro_rules! calls {
    ($($request:ty => $reply:ty, $route:expr;)*) => {
        $(
            impl Call for $request {
                type Reply = $reply;

                fn route(&self) -> Route {
                    $route
                }
            }
        )*
    };
}

macro_rules! node_calls {
    ($($request:ty => $reply:ty, $route:path;)*) => {
        $(
            impl NodeCall for $request {
                type Reply = $reply;

                fn route(role: Role) -> Route {
                    $route(role)
                }
            }
        )*
    };
}

calls! {
    Enrollment => Certificate, Route::Enroll;
    HostEnrollment => Certificate, Route::EnrollHost;
    LateRenewal => Certificate, Route::LateRenewal;
    Connect => Connected, Route::Connect;
    Heartbeat => Ack, Route::Heartbeat;
    Disconnect => Ack, Route::Disconnect;
    RelayPoll => RelayAssignment, Route::ProxyRelay;
}

node_calls! {
    IdentityQuery => MemberInfo, Route::Identity;
    Renewal => Certificate, Route::Renew;
    BindRequest => Binding, Route::PeerBinding;
    Check => Binding, Route::PeerAuthority;
}
