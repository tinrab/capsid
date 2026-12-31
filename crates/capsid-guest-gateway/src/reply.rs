use capsid_error::{Error, Result};
use capsid_identity::Voucher;
use capsid_model::{
    DurableClassId, FunctionId, NodeId, ProjectId, ScriptId, WorkloadId,
    bucket::{Bucket, Deletion, Listing, Object},
    ca,
    durable::SandboxCall,
    event,
    function::{Answer, KeptPart, Next, Part, Payload, Receipt, Slept, StreamPage, Submitted},
    guest_api::{Child, ChildCommand, ChildLogs},
    kind::{CustomObject, Work},
    kms, ledger,
    private_network::ServiceView,
    script::{Claimed, EventLease, HostView, LoadedVersion},
    workload::Handover,
};
use capsid_protocol::{
    GuestResult,
    identity::{Certificate, Issued, Token},
    secrets::{CredentialValues, SecretValues},
};
use serde::{Deserialize, Serialize};

use crate::children;

// Who an unexpected reply comes from.
const AUTHORITY: &str = "the guest authority";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum GuestReply {
    Children(Vec<Child>),

    Child(Box<Child>),

    Logs(ChildLogs),

    Command(ChildCommand),

    Attach(Box<children::Attachment>),

    Result(GuestResult),

    Scripts(HostView),

    ScriptVersion(Box<LoadedVersion>),

    Claimed(Claimed),

    EventLease(EventLease),

    // A script of the host's project, which acts with its own roles.
    Script(ScriptId),

    // The workload of a sandbox, which acts with the workload's roles.
    Workload(WorkloadId),

    Work(Work),

    CustomObject(Box<CustomObject>),

    Token(Token),

    Certificate(Box<Certificate>),

    Secrets(SecretValues),

    Credentials(CredentialValues),

    // The key of a checkpoint or a volume.
    Key(Vec<u8>),

    Events(event::Page),

    Service(ServiceView),

    Next { function: FunctionId, next: Next },

    Submitted(Submitted),

    Answers(Vec<Answer>),

    Stream(StreamPage),

    Part(Part),

    KeptPart(KeptPart),

    Durable(Reach),

    Step(Option<Payload>),

    Slept(Slept),

    Receipt(Receipt),

    Buckets(Vec<Bucket>),

    Admitted(Admitted),

    Object(Box<Object>),

    ReadableObject(Box<ReadableObject>),

    // The object a delete removed, if there was one.
    Deleted(Option<Box<Object>>),

    Deletion(Deletion),

    Listing(Listing),

    Kms(kms::Answer),

    Issued(Issued),

    Bundle(ca::Bundle),

    Signed(ca::Signed),

    // A ledger the acting script binds.
    Ledger(ledger::Binding),

    LedgerShards(Vec<ledger::ListedShard>),

    AssignedShards(ledger::AssignedShards),

    Handover(Handover),

    Done,
}

// Where a guest's request to a durable goes.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Reach {
    // To the owner of the key's shard, through the worker's routes.
    Script { class: DurableClassId },

    // To the key's sandbox, which runs on `node`.
    Sandbox { node: NodeId, call: SandboxCall },

    // Its sandbox is starting; ask again.
    Starting { blocked: Option<String> },
}

// What the leader admits of a step on an object's bytes.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admitted {
    pub project: ProjectId,

    // The most bytes one object of the bucket may hold.
    pub most: u64,

    // The workers that hold the blob or are to.
    pub holders: Vec<NodeId>,

    // Proves the admission to the holders; none without a cluster.
    pub voucher: Option<Voucher>,
}

// An object, with what the leader admits for a read of its bytes.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadableObject {
    pub object: Object,

    pub admitted: Admitted,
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
                        _ => Err(Error::unexpected_reply(AUTHORITY)),
                    }
                }
            }
        )*
    };
}

replies! {
    Children(children) => Vec<Child> = children;
    Child(child) => Child = *child;
    Logs(logs) => ChildLogs = logs;
    Command(command) => ChildCommand = command;
    Attach(attachment) => children::Attachment = *attachment;
    Result(result) => GuestResult = result;
    Scripts(view) => HostView = view;
    ScriptVersion(version) => LoadedVersion = *version;
    Claimed(claimed) => Claimed = claimed;
    EventLease(lease) => EventLease = lease;
    Work(work) => Work = work;
    CustomObject(object) => CustomObject = *object;
    Token(token) => Token = token;
    Certificate(certificate) => Certificate = *certificate;
    Secrets(secrets) => SecretValues = secrets;
    Credentials(credentials) => CredentialValues = credentials;
    Key(key) => Vec<u8> = key;
    Events(page) => event::Page = page;
    Service(view) => ServiceView = view;
    Submitted(submitted) => Submitted = submitted;
    Answers(answers) => Vec<Answer> = answers;
    Stream(page) => StreamPage = page;
    Part(part) => Part = part;
    KeptPart(kept) => KeptPart = kept;
    Durable(reach) => Reach = reach;
    Step(value) => Option<Payload> = value;
    Slept(slept) => Slept = slept;
    Receipt(receipt) => Receipt = receipt;
    Buckets(buckets) => Vec<Bucket> = buckets;
    Admitted(admitted) => Admitted = admitted;
    Object(object) => Object = *object;
    ReadableObject(readable) => ReadableObject = *readable;
    Deletion(deletion) => Deletion = deletion;
    Deleted(object) => Option<Object> = object.map(|object| *object);
    Listing(listing) => Listing = listing;
    Kms(answer) => kms::Answer = answer;
    Issued(issued) => Issued = issued;
    Bundle(bundle) => ca::Bundle = bundle;
    Signed(signed) => ca::Signed = signed;
    Ledger(binding) => ledger::Binding = binding;
    LedgerShards(shards) => Vec<ledger::ListedShard> = shards;
    AssignedShards(shards) => ledger::AssignedShards = shards;
    Handover(handover) => Handover = handover;
}

impl TryFrom<GuestReply> for Next {
    type Error = Error;

    fn try_from(reply: GuestReply) -> Result<Self> {
        match reply {
            GuestReply::Next { next, .. } => Ok(next),
            _ => Err(Error::unexpected_reply(AUTHORITY)),
        }
    }
}

impl TryFrom<GuestReply> for () {
    type Error = Error;

    fn try_from(reply: GuestReply) -> Result<Self> {
        match reply {
            GuestReply::Done => Ok(()),
            _ => Err(Error::unexpected_reply(AUTHORITY)),
        }
    }
}
