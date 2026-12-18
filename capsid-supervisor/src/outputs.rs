use std::io::{self, Read};

use capsid_attempt::SupervisorConfig;
use capsid_core::{ErrorReport, diagnostic, units::mib};
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::dataset::Mount;
use capsid_protocol::{
    HashingReader, RequestId,
    copy::{self, Ack, Action, Measured, Request, Response},
    ports, read_frame, write_frame,
};
use capsid_runtime::{Channel, RuntimeConfig};

// Keeps the new versions of datasets that a VM's application wrote, which
// leave through the guest before the VM stops; gVisor's are read on the host
// once the sandbox has ended. A version that can't be kept is reported, and
// the attempt publishes none for it.
pub(crate) fn collect(channel: &Channel, state: &StateRoot, config: &SupervisorConfig) {
    if !matches!(config.runtime, RuntimeConfig::Firecracker(_)) {
        return;
    }

    for mount in &config.spec.datasets {
        let Some(writer) = writer(config, mount) else {
            continue;
        };
        let most = mib(u64::from(config.spec.resources.writable_mib));
        if let Err(error) = receive(channel, state, config, &mount.target, &writer, most) {
            diagnostic::error!(
                "the new version of dataset {} was not kept: {}",
                mount.dataset,
                error.report()
            );
        }
    }
}

// The writer of the new version that `mount` takes, when it takes one.
pub(crate) fn writer(config: &SupervisorConfig, mount: &Mount) -> Option<dataset::Writer> {
    let pinned = mount.pinned.as_ref().filter(|_| mount.writes())?;
    Some(dataset::Writer {
        instance: config.instance,
        attempt: config.attempt,
        dataset: pinned.dataset,
        project: pinned.project,
    })
}

fn receive(
    channel: &Channel,
    state: &StateRoot,
    config: &SupervisorConfig,
    target: &str,
    writer: &dataset::Writer,
    most: u64,
) -> Result<()> {
    let request_id = RequestId::new();
    let action = Action::Tree {
        path: target.as_bytes().to_vec(),
    };
    let mut guest = channel.connect(ports::COPY, action.deadline())?;
    write_frame(
        &mut guest,
        &Request {
            version: capsid_protocol::VERSION,
            attempt_id: config.attempt,
            request_id,
            action,
        },
    )?;
    match read_frame::<Response>(&mut guest)? {
        Response::Ready => {}
        Response::Rejected { message } | Response::Uncertain { message } => {
            return Err(Error::conflict(message));
        }
        Response::Complete { .. } => {
            return Err(Error::internal(
                "the guest answered a tree request out of order",
            ));
        }
    }

    let (bytes, digest) = match read_frame::<Measured>(&mut guest)? {
        Measured::Ready { bytes, digest } => (bytes, digest),
        Measured::Rejected { message } => return Err(Error::conflict(message)),
    };
    if bytes > copy::MAX_LAYER_BYTES {
        return Err(Error::invalid(
            "the new version is larger than a VM may send",
        ));
    }

    let tar = HashingReader::new(Read::take(&mut guest, bytes));
    dataset::collect_archive(state, tar, writer, bytes, most, |mut tar| {
        io::copy(&mut tar, &mut io::sink())?;
        if tar.length() != bytes || tar.digest() != digest {
            return Err(Error::internal("the new version differs from its measure"));
        }
        Ok(())
    })?;
    match read_frame::<Response>(&mut guest)? {
        Response::Complete { receipt }
            if receipt.request_id == request_id && receipt.identity == digest =>
        {
            write_frame(&mut guest, &Ack { request_id })?;
            Ok(())
        }
        _ => Err(Error::internal(
            "the guest did not complete the new version",
        )),
    }
}
