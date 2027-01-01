use std::{future::Future, pin::Pin};

use capsid_client::Attachment;
use capsid_error::Result;

use crate::{
    GuestCall, GuestReply,
    api::{ApiReply, ApiRequest, ApiSender},
};

pub type Answering<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

// The way from a worker to the leader, for what its guests ask.
pub trait Leader: Send + Sync + 'static {
    // The guest authority's answer.
    fn answer(&self, call: GuestCall) -> Answering<'_, GuestReply>;

    // The project API's answer.
    fn request(&self, request: ApiRequest) -> Answering<'_, ApiReply>;

    // A connection to the project API for one request of `sender` that
    // upgrades, such as an exec session, which the caller sends there itself.
    fn connect(&self, sender: ApiSender) -> Answering<'_, Attachment>;
}
