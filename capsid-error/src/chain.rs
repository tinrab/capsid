use std::{error::Error as StdError, io};

use capsid_database::StoreError;
use capsid_model::Category;

use crate::Error;

const MAX_CHAIN_DEPTH: usize = 16;

pub fn io_category(error: &io::Error) -> Category {
    retained_category(error).unwrap_or_else(|| Category::from_io_kind(error.kind()))
}

pub fn retained_category(error: &(dyn StdError + 'static)) -> Option<Category> {
    chain(error).find_map(|error| {
        if let Some(store) = error.downcast_ref::<StoreError>() {
            return Some(store.category());
        }

        if let Some(model) = error.downcast_ref::<capsid_model::Error>() {
            return Some(model.category());
        }

        if let Some(host) = error.downcast_ref::<capsid_host::Error>() {
            return match host {
                capsid_host::Error::Io(_) => None,
                host => Some(host.category()),
            };
        }

        if let Some(runtime) = error.downcast_ref::<capsid_runtime::Error>() {
            return match runtime {
                capsid_runtime::Error::Io(_) => None,
                runtime => Some(runtime.category()),
            };
        }

        if let Some(identity) = error.downcast_ref::<capsid_identity::Error>() {
            return match identity {
                capsid_identity::Error::Io(_)
                | capsid_identity::Error::Host(capsid_host::Error::Io(_)) => None,
                identity => Some(identity.category()),
            };
        }

        if let Some(egress) = error.downcast_ref::<capsid_egress::Error>() {
            return match egress {
                capsid_egress::Error::Io(_) => None,
                egress => Some(egress.category()),
            };
        }

        if let Some(client) = error.downcast_ref::<capsid_client::Error>() {
            return match client {
                capsid_client::Error::Io(_)
                | capsid_client::Error::Host(capsid_host::Error::Io(_)) => None,
                client => Some(client.category()),
            };
        }

        match error.downcast_ref::<Error>()? {
            Error::Io(_) => None,
            error => Some(error.category()),
        }
    })
}

fn chain<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |&error| next(error)).take(MAX_CHAIN_DEPTH)
}

fn next<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a (dyn StdError + 'static)> {
    if let Some(io) = error.downcast_ref::<io::Error>() {
        return io.get_ref().map(|inner| inner as &(dyn StdError + 'static));
    }

    if let Some(capsid_host::Error::Io(io)) = error.downcast_ref::<capsid_host::Error>() {
        return Some(io);
    }

    match error.downcast_ref::<capsid_identity::Error>() {
        Some(capsid_identity::Error::Io(io)) => return Some(io),
        Some(capsid_identity::Error::Host(host)) => return Some(host),
        _ => {}
    }

    if let Some(capsid_client::Error::Host(host)) = error.downcast_ref::<capsid_client::Error>() {
        return Some(host);
    }

    if let Some(egress) = error.downcast_ref::<capsid_egress::Error>() {
        return egress.inner();
    }

    if let Some(runtime) = error.downcast_ref::<capsid_runtime::Error>() {
        return runtime.inner();
    }

    match error.downcast_ref::<Error>() {
        Some(error) => error.inner(),
        None => error.source(),
    }
}

pub(crate) fn files_category(error: &capsid_file::Error) -> Category {
    match error {
        capsid_file::Error::Io(error) => io_category(error),
        capsid_file::Error::Json(_)
        | capsid_file::Error::Nul(_)
        | capsid_file::Error::Invalid(_) => Category::InvalidInput,
        capsid_file::Error::Source(_) => Category::Internal,
        capsid_file::Error::Interrupted { source, .. } => files_category(source),
    }
}

pub fn find<'a, T: StdError + 'static>(error: &'a (dyn StdError + 'static)) -> Option<&'a T> {
    chain(error).find_map(|error| error.downcast_ref::<T>())
}

pub fn leader<'a>(error: &'a (dyn StdError + 'static)) -> Option<Option<&'a str>> {
    chain(error).find_map(|error| {
        if let Some(Error::NotLeader { leader }) = error.downcast_ref::<Error>() {
            return Some(leader.as_deref());
        }

        if let Some(StoreError::NotLeader) = error.downcast_ref::<StoreError>() {
            return Some(None);
        }

        if let Some(capsid_client::Error::NotLeader) = error.downcast_ref::<capsid_client::Error>()
        {
            return Some(None);
        }

        match error.downcast_ref::<capsid_raft::Error>() {
            Some(capsid_raft::Error::NotLeader { leader }) => Some(leader.as_deref()),
            _ => None,
        }
    })
}
