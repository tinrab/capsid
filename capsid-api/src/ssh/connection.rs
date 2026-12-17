use std::{collections::HashSet, future, net::SocketAddr, sync::Arc};

use capsid_core::{Category, ErrorReport, diagnostic};
use capsid_model::{activity::Entry, time::UnixMillis};
use russh::{
    Channel, ChannelId, ChannelOpenFailure, Pty,
    keys::Certificate,
    server::{Auth, ChannelOpenHandle, Handler, Msg, Session},
};

use crate::{
    control::activity::Record,
    ssh::{
        Authorized, Gateway, SFTP,
        certificate::{self, Presented},
        forward, shell,
    },
};

// The certificate a connection signed in with and the sandbox it named.
#[derive(Debug, Clone)]
pub(crate) struct SignedIn {
    pub presented: Presented,

    pub login: String,
}

// One client connection.
pub(crate) struct Connection {
    gateway: Arc<Gateway>,

    peer: SocketAddr,

    signed_in: Option<SignedIn>,

    // The channels that serve SFTP, which end when the client's input does.
    sftp: HashSet<ChannelId>,
}

impl Connection {
    pub(crate) fn new(gateway: Arc<Gateway>, peer: SocketAddr) -> Self {
        Self {
            gateway,
            peer,
            signed_in: None,
            sftp: HashSet::new(),
        }
    }

    fn record(&self, authorized: &Authorized, login: &str) {
        let Some(caller) = authorized.state.caller.as_deref() else {
            return;
        };
        let entry = Entry {
            sequence: 0,
            at: UnixMillis::now(),
            principal: caller.principal.clone(),
            project: caller.acting(),
            project_name: None,
            method: "SSH".to_owned(),
            route: "ssh.connect".to_owned(),
            path: login.to_owned(),
            request_id: None,
            status: 200,
            category: None,
            peer: Some(self.peer.to_string()),
        };
        if let Err(error) = self.gateway.state.controller.send(Record { entry }) {
            diagnostic::warning!("SSH activity was not recorded: {}", error.report());
        }
    }
}

impl Handler for Connection {
    type Error = russh::Error;

    // A certificate that no authority of the cluster signed is refused here.
    // One whose principals may not reach the sandbox signs in, and each
    // channel answers with the reason, which a refused sign-in can't carry.
    async fn auth_openssh_certificate(
        &mut self,
        user: &str,
        certificate: &Certificate,
    ) -> Result<Auth, Self::Error> {
        let Ok(presented) = certificate::check(certificate, UnixMillis::now().as_secs()) else {
            return Ok(Auth::reject());
        };
        match self.gateway.authorize(&presented, user).await {
            Ok(authorized) => self.record(&authorized, user),
            Err(error) if error.category() == Category::Unauthenticated => {
                return Ok(Auth::reject());
            }
            Err(_) => {}
        }

        self.signed_in = Some(SignedIn {
            presented,
            login: user.to_owned(),
        });
        Ok(Auth::Accept)
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        // Dropping the reply refuses the channel.
        let Some(signed_in) = self.signed_in.clone() else {
            return Ok(());
        };
        reply.accept().await;
        tokio::spawn(shell::run(
            channel,
            Arc::clone(&self.gateway),
            signed_in,
            session.handle(),
        ));
        Ok(())
    }

    // `ssh -L` to a port on the sandbox's loopback; any other host is
    // refused.
    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host: &str,
        port: u32,
        _originator: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let (Some(signed_in), Some(port)) = (self.signed_in.clone(), forward::port(host, port))
        else {
            reply
                .reject(ChannelOpenFailure::AdministrativelyProhibited)
                .await;
            return Ok(());
        };
        let gateway = Arc::clone(&self.gateway);
        tokio::spawn(async move {
            forward::forward(channel, reply, &gateway, &signed_in, port).await;
        });
        Ok(())
    }

    // The channel's task reads the request too; these only answer it.
    fn pty_request(
        &mut self,
        channel: ChannelId,
        _term: &str,
        _columns: u32,
        _rows: u32,
        _pixel_width: u32,
        _pixel_height: u32,
        _modes: &[(Pty, u32)],
        session: &mut Session,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        future::ready(session.channel_success(channel))
    }

    fn env_request(
        &mut self,
        channel: ChannelId,
        _name: &str,
        _value: &str,
        session: &mut Session,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        future::ready(session.channel_success(channel))
    }

    fn shell_request(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        future::ready(session.channel_success(channel))
    }

    fn exec_request(
        &mut self,
        channel: ChannelId,
        _command: &[u8],
        session: &mut Session,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        future::ready(session.channel_success(channel))
    }

    fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        future::ready(if name == SFTP {
            self.sftp.insert(channel);
            session.channel_success(channel)
        } else {
            session.channel_failure(channel)
        })
    }

    // An SFTP client waits for the status, as from a command, before it
    // exits; `scp` without one exits 1 after a copy that worked.
    fn channel_eof(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        future::ready(if self.sftp.remove(&channel) {
            session
                .exit_status_request(channel, 0)
                .and_then(|()| session.eof(channel))
                .and_then(|()| session.close(channel))
        } else {
            Ok(())
        })
    }

    fn x11_request(
        &mut self,
        channel: ChannelId,
        _single_connection: bool,
        _protocol: &str,
        _cookie: &str,
        _screen: u32,
        session: &mut Session,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        future::ready(session.channel_failure(channel))
    }
}
