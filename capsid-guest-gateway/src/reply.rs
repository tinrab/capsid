use capsid_error::{Error, Result};
use capsid_model::{
    FunctionId, event,
    function::{Answer, KeptPart, Next, Part, StreamPage, Submitted},
    ledger::LedgerReply,
    private_network::ServiceView,
    script::{Claimed, HostView, LoadedVersion},
};
use capsid_protocol::{
    GuestResult,
    identity::{Certificate, Token},
    secrets::{CredentialValues, SecretValues},
};
use serde::{Deserialize, Serialize};

use crate::{
    Broker,
    children::{self, Child, ChildCommand, ChildLogs},
};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestReply {
    Ledger(LedgerReply),

    Brokers(Vec<Broker>),

    Children(Vec<Child>),

    Child(Box<Child>),

    Logs(ChildLogs),

    Command(ChildCommand),

    Attach(Box<children::Attachment>),

    Result(GuestResult),

    Scripts(HostView),

    ScriptVersion(Box<LoadedVersion>),

    Claimed(Claimed),

    Token(Token),

    Certificate(Box<Certificate>),

    Secrets(SecretValues),

    Credentials(CredentialValues),

    Events(event::Page),

    Service(ServiceView),

    Next { function: FunctionId, next: Next },

    Submitted(Submitted),

    Answers(Vec<Answer>),

    Stream(StreamPage),

    Part(Part),

    KeptPart(KeptPart),

    Done,
}

pub(crate) fn unexpected() -> Error {
    Error::internal("guest authority returned an unexpected reply")
}

// Each kind of answer from the reply that carries it; any other reply is an
// authority error.
macro_rules! replies {
    ($($variant:ident($value:ident) => $answer:ty = $unwrap:expr;)*) => {
        $(
            impl TryFrom<GuestReply> for $answer {
                type Error = Error;

                fn try_from(reply: GuestReply) -> Result<Self> {
                    match reply {
                        GuestReply::$variant($value) => Ok($unwrap),
                        _ => Err(unexpected()),
                    }
                }
            }
        )*
    };
}

replies! {
    Ledger(reply) => LedgerReply = reply;
    Brokers(brokers) => Vec<Broker> = brokers;
    Children(children) => Vec<Child> = children;
    Child(child) => Child = *child;
    Logs(logs) => ChildLogs = logs;
    Command(command) => ChildCommand = command;
    Attach(attachment) => children::Attachment = *attachment;
    Result(result) => GuestResult = result;
    Scripts(view) => HostView = view;
    ScriptVersion(version) => LoadedVersion = *version;
    Claimed(claimed) => Claimed = claimed;
    Token(token) => Token = token;
    Certificate(certificate) => Certificate = *certificate;
    Secrets(secrets) => SecretValues = secrets;
    Credentials(credentials) => CredentialValues = credentials;
    Events(page) => event::Page = page;
    Service(view) => ServiceView = view;
    Submitted(submitted) => Submitted = submitted;
    Answers(answers) => Vec<Answer> = answers;
    Stream(page) => StreamPage = page;
    Part(part) => Part = part;
    KeptPart(kept) => KeptPart = kept;
}

impl TryFrom<GuestReply> for Next {
    type Error = Error;

    fn try_from(reply: GuestReply) -> Result<Self> {
        match reply {
            GuestReply::Next { next, .. } => Ok(next),
            _ => Err(unexpected()),
        }
    }
}

impl TryFrom<GuestReply> for () {
    type Error = Error;

    fn try_from(reply: GuestReply) -> Result<Self> {
        match reply {
            GuestReply::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }
}
